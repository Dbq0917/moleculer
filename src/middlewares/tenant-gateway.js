/*
 * moleculer
 * Copyright (c) 2026 MoleculerJS (https://github.com/moleculerjs/moleculer)
 * MIT Licensed
 */

"use strict";

const fs = require("fs");
const path = require("path");
const crypto = require("crypto");
const _ = require("lodash");
const { isFunction, isString } = require("../utils");

/**
 * Tenant gateway layer.
 *
 * Every gateway node sees the same tenant assignment table (a JSON file on a
 * shared filesystem, or any pluggable {@link TableStore}). The table is the
 * single source of truth for:
 *
 *  - which machine owns each tenant (stable tenant affinity),
 *  - the per-tenant consumption offset ("位点") that must survive restarts,
 *  - the ownership lease and the fencing epoch used to reject writes from a
 *    node that lost ownership during a failover or a graceful migration.
 *
 * Legacy table files (plain `tenant -> node` maps, v1 documents, entries using
 * `machine`/`position`/`cursor` field names) are normalized on load and every
 * missing field is filled with a default.
 *
 * The companion middleware factory {@link tenantGatewayMiddleware} wires the
 * guard into Moleculer action handling: an incoming call is routed by tenant
 * key to the owning node and the record offset is committed only after the
 * handler succeeds and the lease epoch still matches the table.
 *
 * @example
 * const { TenantGateway, FileTableStore } = require("moleculer").Middlewares.TenantGateway;
 *
 * const gateway = new TenantGateway({
 *   nodeId: "gw-a",
 *   tablePath: "/shared/gateway/tenant-table.json",
 *   leaseTtl: 10000
 * });
 * await gateway.start();
 *
 * // On the gateway that receives a tenant record:
 * await gateway.processRecord("tenant-1", { offset: 42 }, async record => {
 *   return consume(record);
 * });
 *
 * // When a machine is lost:
 * await gateway.failoverNode("gw-b");
 *
 * // Graceful move without interrupting in-flight work:
 * await ownerGateway.migrateTenant("tenant-1", "gw-c");
 */

const TABLE_FORMAT_NAME = "moleculer-tenant-gateway-table";
const TABLE_VERSION = 2;

const DEFAULT_LEASE_TTL = 10000;
const DEFAULT_RENEW_INTERVAL = 5000;
const DEFAULT_LOCK_TIMEOUT_MS = 5000;
const DEFAULT_LOCK_RETRY_MS = 10;
const DEFAULT_LOCK_STALE_MS = 15000;
const DEFAULT_DRAIN_TIMEOUT_MS = 30000;

class TenantGatewayError extends Error {
	constructor(message, details) {
		super(message);
		this.name = "TenantGatewayError";
		if (details !== undefined) this.details = details;
	}
}

/** The shared table document cannot be parsed or has an unsupported shape. */
class TenantTableFormatError extends TenantGatewayError {
	constructor(message, details) {
		super(message, details);
		this.name = "TenantTableFormatError";
	}
}

/** A request reached a gateway that is not the current owner of the tenant. */
class NotTenantOwnerError extends TenantGatewayError {
	/**
	 * @param {string} tenantId
	 * @param {string|null} ownerNode
	 * @param {string} nodeId
	 */
	constructor(tenantId, ownerNode, nodeId) {
		super(`Tenant "${tenantId}" is owned by "${ownerNode ?? "none"}", not by "${nodeId}".`, {
			tenantId,
			ownerNode: ownerNode ?? null,
			nodeId
		});
		this.name = "NotTenantOwnerError";
		this.tenantId = tenantId;
		this.ownerNode = ownerNode ?? null;
		this.nodeId = nodeId;
	}
}

/**
 * A fenced write (offset commit or state update) carried an epoch that is no
 * longer current. This is the guard that prevents a retired owner from moving
 * the offset after a failover/migration, which would otherwise process the same
 * record on two machines.
 */
class StaleLeaseError extends TenantGatewayError {
	/**
	 * @param {string} tenantId
	 * @param {Object} info
	 * @param {number} info.expectedEpoch
	 * @param {number} info.actualEpoch
	 * @param {string|null} info.ownerNode
	 * @param {string} info.nodeId
	 */
	constructor(tenantId, info) {
		super(
			`Stale lease epoch for tenant "${tenantId}": table is at epoch ${info.expectedEpoch} on "${info.ownerNode}", ` +
				`but the write used epoch ${info.actualEpoch} from "${info.nodeId}".`,
			{ tenantId, ...info }
		);
		this.name = "StaleLeaseError";
		this.tenantId = tenantId;
		this.expectedEpoch = info.expectedEpoch;
		this.actualEpoch = info.actualEpoch;
	}
}

/** A migration/failover handoff could not be completed safely. */
class TenantMigrationError extends TenantGatewayError {
	constructor(message, details) {
		super(message, details);
		this.name = "TenantMigrationError";
	}
}

function sleep(ms) {
	return new Promise(resolve => setTimeout(resolve, ms));
}

function toNonNegativeInt(value, fallback = 0) {
	const n = Number(value);
	if (!Number.isFinite(n) || n < 0) return fallback;
	return Math.floor(n);
}

function toTimestamp(value, fallback = 0) {
	const n = Number(value);
	return Number.isFinite(n) && n > 0 ? n : fallback;
}

/** Read the raw table document, treating a missing store/file as empty. */
async function readTableRaw(store) {
	try {
		return await store.read();
	} catch (error) {
		if (error.code === "ENOENT") return null;
		throw error;
	}
}

/**
 * Deterministic 32-bit FNV-1a hash so tenant placement is stable across
 * restarts and across gateway processes without any external dependency.
 *
 * @param {string} value
 * @returns {number}
 */
function fnv1aHash(value) {
	let hash = 0x811c9dc5;
	const str = String(value);
	for (let i = 0; i < str.length; i++) {
		hash ^= str.charCodeAt(i);
		hash = Math.imul(hash, 0x01000193);
	}
	return hash >>> 0;
}

function createEmptyTable(now = Date.now()) {
	return {
		format: TABLE_FORMAT_NAME,
		version: TABLE_VERSION,
		rev: 0,
		updatedAt: now,
		nodes: {},
		tenants: {}
	};
}

function normalizeMigration(raw, now) {
	if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
	const from = raw.from ?? raw.source ?? raw.origin ?? null;
	const to = raw.to ?? raw.target ?? raw.destination ?? raw.node ?? null;
	if (!from || !to) return null;
	return {
		from: String(from),
		to: String(to),
		epoch: toNonNegativeInt(raw.epoch, 0),
		startedAt: toTimestamp(raw.startedAt ?? raw.at ?? raw.started_at, now)
	};
}

/**
 * Normalize one tenant record from any supported table generation.
 *
 * Missing fields get defaults: offset/epoch/counters start at 0, no lease is
 * held, phase is `assigned`, and the shared key-value bag is empty.
 *
 * @param {string} id
 * @param {*} raw
 * @param {number} now
 * @returns {Object}
 */
function normalizeTenantEntry(id, raw, now) {
	const entry = raw && typeof raw === "object" && !Array.isArray(raw) ? raw : {};
	const node =
		entry.node ??
		entry.nodeId ??
		entry.machine ??
		entry.machineId ??
		entry.owner ??
		entry.host ??
		entry.gateway ??
		null;
	const offset = toNonNegativeInt(
		entry.offset ??
			entry.committedOffset ??
			entry.position ??
			entry.cursor ??
			entry.seq ??
			entry.sequence ??
			0
	);
	const epoch = toNonNegativeInt(
		entry.epoch ?? entry.fencingEpoch ?? entry.term ?? entry.version ?? 0
	);
	const phase =
		entry.phase === "migrating" || entry.state === "migrating" || entry.state === "draining"
			? "migrating"
			: "assigned";
	const kvSource = entry.kv ?? entry.data ?? entry.value ?? entry.stateData ?? null;
	return {
		id: String(id),
		node: node === null || node === undefined || node === "" ? null : String(node),
		epoch,
		offset,
		leaseUntil: toTimestamp(
			entry.leaseUntil ??
				entry.leaseExpiresAt ??
				entry.lease_expires_at ??
				entry.expiresAt ??
				entry.lockUntil,
			0
		),
		leaseToken: String(entry.leaseToken ?? entry.token ?? entry.leaseTokenValue ?? ""),
		phase,
		migration: normalizeMigration(
			entry.migration ?? entry.handover ?? entry.pendingMigration,
			now
		),
		processed: toNonNegativeInt(
			entry.processed ?? entry.committed ?? entry.recordCount ?? entry.count ?? offset
		),
		kv:
			kvSource && typeof kvSource === "object" && !Array.isArray(kvSource)
				? _.cloneDeep(kvSource)
				: {},
		updatedAt: toTimestamp(entry.updatedAt ?? entry.updated_at ?? entry.updated, now)
	};
}

function normalizeNodeEntry(id, raw, now) {
	const node = raw && typeof raw === "object" && !Array.isArray(raw) ? raw : {};
	return {
		id: String(id),
		status: node.status === "dead" || node.alive === false ? "dead" : "alive",
		startedAt: toTimestamp(node.startedAt ?? node.started_at ?? node.bootedAt, 0),
		lastSeenAt: toTimestamp(
			node.lastSeenAt ?? node.last_seen_at ?? node.heartbeatAt ?? node.seenAt,
			now
		)
	};
}

/**
 * Parse and normalize a tenant table document, migrating every known legacy
 * shape into the current v2 layout and filling defaults for missing items.
 *
 * Supported inputs:
 *  - `null`/`undefined`/empty string -> a fresh empty v2 table;
 *  - current v2 documents (missing sections/fields are defaulted);
 *  - a plain `{ tenantId: nodeId }` map (the oldest ledger);
 *  - `{ version: 1, tenants: { tenantId: nodeId | entry } }`;
 *  - `{ tenants | assignments | routes | mappings: { ... } }`;
 *  - an array of `{ tenant|id, node|machine, offset|position, ... }` rows;
 *  - a JSON string of any of the above.
 *
 * @param {*} raw
 * @param {{now?: number}} [opts]
 * @returns {Object} normalized v2 table
 */
function normalizeTable(raw, opts = {}) {
	const now = opts.now ?? Date.now();

	if (raw === null || raw === undefined || raw === "") return createEmptyTable(now);

	let document = raw;
	if (isString(raw)) {
		try {
			document = JSON.parse(raw);
		} catch (error) {
			throw new TenantTableFormatError(
				"Tenant gateway table is not valid JSON; refusing to reset it.",
				{
					cause: error
				}
			);
		}
	}

	if (Array.isArray(document)) {
		const tenants = {};
		for (const row of document) {
			if (!row || typeof row !== "object") continue;
			const id = row.tenantId ?? row.tenant ?? row.id ?? row.key;
			if (id === null || id === undefined) continue;
			tenants[String(id)] = row;
		}
		document = { tenants };
	}

	if (!document || typeof document !== "object") {
		throw new TenantTableFormatError(
			"Tenant gateway table must be a JSON object or an array of tenant rows."
		);
	}

	const hasTenantSection =
		"tenants" in document ||
		"assignments" in document ||
		"routes" in document ||
		"mappings" in document ||
		"ledgers" in document;

	let tenantsRaw;
	if (hasTenantSection) {
		tenantsRaw =
			document.tenants ??
			document.assignments ??
			document.routes ??
			document.mappings ??
			document.ledgers ??
			{};
	} else if (
		!("version" in document) &&
		!("format" in document) &&
		!("nodes" in document) &&
		Object.keys(document).length > 0
	) {
		// Oldest format: a flat tenant -> machine map.
		tenantsRaw = document;
	} else {
		tenantsRaw = {};
	}

	if (!tenantsRaw || typeof tenantsRaw !== "object" || Array.isArray(tenantsRaw)) {
		throw new TenantTableFormatError(
			"Tenant table tenant section must be an object keyed by tenant id."
		);
	}

	const nodesRaw =
		document.nodes && typeof document.nodes === "object" && !Array.isArray(document.nodes)
			? document.nodes
			: {};

	const tenants = {};
	for (const [id, entryRaw] of Object.entries(tenantsRaw)) {
		if (entryRaw === null || entryRaw === undefined) continue;
		const entry =
			isString(entryRaw) || typeof entryRaw === "number" ? { node: entryRaw } : entryRaw;
		tenants[id] = normalizeTenantEntry(id, entry, now);
	}

	const nodes = {};
	for (const [id, nodeRaw] of Object.entries(nodesRaw)) {
		nodes[id] = normalizeNodeEntry(id, nodeRaw, now);
	}

	return {
		format: TABLE_FORMAT_NAME,
		version: TABLE_VERSION,
		rev: toNonNegativeInt(document.rev ?? document.revision, 0),
		updatedAt: toTimestamp(document.updatedAt ?? document.updated_at, now),
		nodes,
		tenants
	};
}

/**
 * Storage backend for the shared table. Implementations only need
 * `read()`/`write(data)`; `withLock` serializes read-modify-write cycles.
 */
class TableStore {
	async read() {
		throw new TenantGatewayError("TableStore.read is not implemented.");
	}

	async write(/* data */) {
		throw new TenantGatewayError("TableStore.write is not implemented.");
	}

	async withLock(producer) {
		return producer();
	}
}

/** In-memory store; sharing one instance between gateways simulates a shared table. */
class MemoryTableStore extends TableStore {
	constructor(initial = null) {
		super();
		/** @type {Object|null} */
		this.data = initial ? _.cloneDeep(initial) : null;
		this._chain = Promise.resolve();
	}

	async read() {
		return this.data ? _.cloneDeep(this.data) : null;
	}

	async write(data) {
		this.data = _.cloneDeep(data);
	}

	async withLock(producer) {
		const run = this._chain.then(() => producer());
		// Keep the chain alive even when a producer rejects; the caller still
		// receives the rejection through `run`.
		this._chain = run.catch(() => {});
		return run;
	}
}

/**
 * File-backed shared table. Writes are atomic (temp file + rename) and
 * read-modify-write cycles are serialized with an exclusive `mkdir` lock that
 * works across processes on a shared filesystem.
 */
class FileTableStore extends TableStore {
	/**
	 * @param {string} filePath
	 * @param {Object} [opts]
	 * @param {number} [opts.lockTimeoutMs]
	 * @param {number} [opts.lockRetryMs]
	 * @param {number} [opts.lockStaleMs]
	 */
	constructor(filePath, opts = {}) {
		super();
		this.filePath = filePath;
		this.lockDir = `${filePath}.lock`;
		this.lockTimeoutMs = opts.lockTimeoutMs ?? DEFAULT_LOCK_TIMEOUT_MS;
		this.lockRetryMs = opts.lockRetryMs ?? DEFAULT_LOCK_RETRY_MS;
		this.lockStaleMs = opts.lockStaleMs ?? DEFAULT_LOCK_STALE_MS;
		this.token = crypto.randomBytes(8).toString("hex");
		this._tmpSeq = 0;
	}

	async read() {
		const raw = await fs.promises.readFile(this.filePath, "utf8");
		return JSON.parse(raw);
	}

	async write(data) {
		const tmpFile = path.join(
			path.dirname(this.filePath),
			`.${path.basename(this.filePath)}.tmp-${process.pid}-${++this._tmpSeq}-${this.token}`
		);
		await fs.promises.mkdir(path.dirname(this.filePath), { recursive: true });
		await fs.promises.writeFile(tmpFile, JSON.stringify(data, null, "\t"), "utf8");
		try {
			await fs.promises.rename(tmpFile, this.filePath);
		} catch (error) {
			await fs.promises.unlink(tmpFile).catch(() => {});
			throw error;
		}
	}

	async withLock(producer) {
		await fs.promises.mkdir(path.dirname(this.filePath), { recursive: true });
		const deadline = Date.now() + this.lockTimeoutMs;
		for (;;) {
			try {
				await fs.promises.mkdir(this.lockDir);
				break;
			} catch (error) {
				if (error.code !== "EEXIST") throw error;
				try {
					const stat = await fs.promises.stat(this.lockDir);
					if (Date.now() - stat.mtimeMs > this.lockStaleMs) {
						await fs.promises.rm(this.lockDir, { recursive: true, force: true });
						continue;
					}
				} catch {
					// Lock directory vanished between stat and remove; retry mkdir.
					continue;
				}
				if (Date.now() >= deadline) {
					throw new TenantGatewayError(
						`Timed out acquiring tenant table lock "${this.lockDir}".`
					);
				}
				await sleep(this.lockRetryMs);
			}
		}

		try {
			return await producer();
		} finally {
			await fs.promises.rm(this.lockDir, { recursive: true, force: true }).catch(() => {});
		}
	}
}

/**
 * The shared tenant table. All reads go through the store and are normalized
 * fresh, so multiple gateway instances (or processes) immediately observe
 * assignments and offsets written by peers.
 */
class TenantTable {
	/**
	 * @param {TableStore} store
	 * @param {{now?: Function}} [opts]
	 */
	constructor(store, opts = {}) {
		this.store = store;
		this.now = isFunction(opts.now) ? opts.now : () => Date.now();
		/** @type {Object} */
		this.data = createEmptyTable(this.now());
		this.loaded = false;
	}

	/** Load and normalize the table from the store (missing file -> empty table). */
	async load() {
		const raw = await readTableRaw(this.store);
		this.data = normalizeTable(raw, { now: this.now() });
		this.loaded = true;
		return this.data;
	}

	/** Return a fresh normalized snapshot of the shared table. */
	async snapshot() {
		const raw = await readTableRaw(this.store);
		return normalizeTable(raw, { now: this.now() });
	}

	/**
	 * Read-modify-write the table under the store lock. The producer receives a
	 * deep-cloned draft and may mutate it; the draft is normalized metadata is
	 * bumped and persisted atomically. A throw inside the producer aborts the
	 * write (used by fenced commits).
	 *
	 * @param {(draft: Object) => (Promise<*>|*)} producer
	 * @returns {Promise<*>} the producer's return value
	 */
	async mutate(producer) {
		return this.store.withLock(async () => {
			const raw = await readTableRaw(this.store);
			const current = normalizeTable(raw, { now: this.now() });
			const draft = _.cloneDeep(current);
			const result = await producer(draft);
			draft.format = TABLE_FORMAT_NAME;
			draft.version = TABLE_VERSION;
			draft.rev = (toNonNegativeInt(current.rev, 0) || 0) + 1;
			draft.updatedAt = this.now();
			await this.store.write(draft);
			this.data = _.cloneDeep(draft);
			return result;
		});
	}
}

/**
 * Tenant gateway coordinator. One instance per gateway machine/process.
 *
 * The class is transport-agnostic: the Moleculer middleware at the bottom of
 * this file adapts it to broker actions, while tests and standalone workers
 * can drive it directly.
 */
class TenantGateway {
	/**
	 * @param {Object} [options]
	 * @param {string} [options.nodeId] Stable identity of this gateway machine.
	 * @param {ServiceBroker} [options.broker] Optional Moleculer broker (used for nodeID/logger).
	 * @param {string} [options.tablePath] Path to the shared JSON table file.
	 * @param {TableStore} [options.store] Custom table store.
	 * @param {TenantTable} [options.table] Prebuilt table.
	 * @param {number} [options.leaseTtl] Lease lifetime in ms (default 10000).
	 * @param {number} [options.renewInterval] Lease/heartbeat renewal interval ms (0 disables).
	 * @param {number} [options.lockTimeoutMs]
	 * @param {number} [options.lockRetryMs]
	 * @param {number} [options.lockStaleMs]
	 * @param {number} [options.drainTimeoutMs]
	 * @param {Function} [options.now] Clock injection for deterministic tests.
	 * @param {Object} [options.logger] Logger with info/warn/error methods.
	 * @param {(tenantId:string, nodeIds:string[], draft:Object)=>string} [options.placement]
	 *        Custom replacement-node selector.
	 */
	constructor(options = {}) {
		this.options = {
			leaseTtl: DEFAULT_LEASE_TTL,
			renewInterval: DEFAULT_RENEW_INTERVAL,
			lockTimeoutMs: DEFAULT_LOCK_TIMEOUT_MS,
			lockRetryMs: DEFAULT_LOCK_RETRY_MS,
			lockStaleMs: DEFAULT_LOCK_STALE_MS,
			drainTimeoutMs: DEFAULT_DRAIN_TIMEOUT_MS,
			...options
		};

		/** @type {() => number} */
		this.now = isFunction(options.now) ? options.now : () => Date.now();
		this.logger = options.logger || (options.broker && options.broker.logger) || null;
		this.nodeId =
			options.nodeId ||
			(options.broker && options.broker.nodeID) ||
			`tenant-gw-${crypto.randomBytes(5).toString("hex")}`;

		if (options.table) {
			this.table = options.table;
		} else if (options.store) {
			this.table = new TenantTable(options.store, { now: this.now });
		} else if (options.tablePath) {
			this.table = new TenantTable(
				new FileTableStore(options.tablePath, {
					lockTimeoutMs: this.options.lockTimeoutMs,
					lockRetryMs: this.options.lockRetryMs,
					lockStaleMs: this.options.lockStaleMs
				}),
				{ now: this.now }
			);
		} else {
			this.table = new TenantTable(new MemoryTableStore(), { now: this.now });
		}

		/** @type {Map<string, Promise>} per-tenant processing chain (ordered execution) */
		this._queues = new Map();
		/** @type {Map<string, Set<Promise>>} in-flight processing promises per tenant */
		this._inflight = new Map();
		/** @type {Map<string, {epoch:number, token:string, expiresAt:number}>} */
		this._leaseCache = new Map();
		/** @type {Set<string>} tenants currently in a migration drain window */
		this._draining = new Set();
		this._timer = null;
		this._started = false;
	}

	_log(level, message, ...args) {
		if (this.logger && isFunction(this.logger[level])) {
			this.logger[level](message, ...args);
		}
	}

	/**
	 * Load the shared table, announce this node and reclaim the tenants whose
	 * assignment still points at this stable node id. Offsets are read from the
	 * table, so a restart resumes where it stopped instead of starting from 0.
	 *
	 * @returns {Promise<{nodeId:string, reclaimed:Array<{tenantId:string, offset:number, epoch:number}>}>}
	 */
	async start() {
		if (this._started) return { nodeId: this.nodeId, reclaimed: [] };
		await this.table.load();
		await this.registerNode(this.nodeId);
		const reclaimed = await this.reclaim(this.nodeId);
		this._started = true;
		this._log(
			"info",
			`Tenant gateway "${this.nodeId}" started; reclaimed ${reclaimed.length} tenant(s).`
		);

		if (this.options.renewInterval > 0) {
			this._timer = setInterval(() => {
				this.renew().catch(error =>
					this._log("warn", `Tenant lease renewal failed: ${error.message}`)
				);
			}, this.options.renewInterval);
			if (isFunction(this._timer.unref)) this._timer.unref();
		}
		return { nodeId: this.nodeId, reclaimed };
	}

	/** Stop renewal timers. Does not mark the node dead (graceful stop). */
	async stop() {
		if (this._timer) {
			clearInterval(this._timer);
			this._timer = null;
		}
		this._started = false;
	}

	/**
	 * Upsert a gateway node in the shared table as alive.
	 * @param {string} [nodeId]
	 */
	async registerNode(nodeId = this.nodeId) {
		return this.table.mutate(draft => {
			const existing = draft.nodes[nodeId];
			draft.nodes[nodeId] = {
				id: nodeId,
				status: "alive",
				startedAt: existing?.startedAt || this.now(),
				lastSeenAt: this.now()
			};
			return _.cloneDeep(draft.nodes[nodeId]);
		});
	}

	/** Refresh the heartbeat timestamp of a node. @param {string} [nodeId] */
	async heartbeat(nodeId = this.nodeId) {
		return this.table.mutate(draft => {
			if (!draft.nodes[nodeId]) {
				draft.nodes[nodeId] = {
					id: nodeId,
					status: "alive",
					startedAt: this.now(),
					lastSeenAt: this.now()
				};
			} else {
				draft.nodes[nodeId].status = "alive";
				draft.nodes[nodeId].lastSeenAt = this.now();
			}
			return _.cloneDeep(draft.nodes[nodeId]);
		});
	}

	/** Mark a node dead in the shared table. @param {string} nodeId */
	async markNodeDead(nodeId) {
		return this.table.mutate(draft => {
			if (draft.nodes[nodeId]) {
				draft.nodes[nodeId].status = "dead";
				draft.nodes[nodeId].lastSeenAt = this.now();
			}
			return Boolean(draft.nodes[nodeId]);
		});
	}

	/**
	 * Mark alive nodes whose heartbeat is older than `maxAgeMs` as dead.
	 * @param {number} maxAgeMs
	 * @returns {Promise<string[]>} ids newly marked dead
	 */
	async reapDeadNodes(maxAgeMs) {
		const cutoff = this.now() - maxAgeMs;
		return this.table.mutate(draft => {
			const reaped = [];
			for (const node of Object.values(draft.nodes)) {
				if (node.status === "alive" && node.lastSeenAt > 0 && node.lastSeenAt < cutoff) {
					node.status = "dead";
					reaped.push(node.id);
				}
			}
			return reaped;
		});
	}

	/** @param {Object} snapshot @returns {string[]} alive node ids sorted */
	aliveNodeIds(snapshot) {
		return Object.values(snapshot.nodes)
			.filter(node => node.status !== "dead")
			.map(node => node.id)
			.sort();
	}

	/**
	 * Stable placement for a new tenant: FNV hash over the sorted alive node
	 * list. Existing assignments are never recomputed by this method.
	 * @param {string} tenantId
	 * @param {string[]} nodeIds
	 * @returns {string}
	 */
	pickNodeId(tenantId, nodeIds) {
		const ids = [...new Set(nodeIds.filter(Boolean))].sort();
		if (ids.length === 0)
			throw new TenantGatewayError(
				"No alive gateway nodes are available for tenant placement."
			);
		if (ids.length === 1) return ids[0];
		return ids[fnv1aHash(tenantId) % ids.length];
	}

	/**
	 * Choose a replacement node for a tenant whose owner is gone: least loaded
	 * (fewest assigned tenants in the current draft), deterministic hash tie-break.
	 *
	 * @param {string} tenantId
	 * @param {string[]} aliveIds
	 * @param {Object} draft
	 * @returns {string}
	 */
	chooseReplacement(tenantId, aliveIds, draft) {
		if (isFunction(this.options.placement)) {
			const custom = this.options.placement(tenantId, [...aliveIds].sort(), draft);
			if (custom) return String(custom);
		}
		const ids = [...new Set(aliveIds.filter(Boolean))].sort();
		if (ids.length === 0)
			throw new TenantGatewayError("No alive gateway nodes are available for failover.");
		const load = new Map(ids.map(id => [id, 0]));
		for (const entry of Object.values(draft.tenants)) {
			if (entry.node && load.has(entry.node)) load.set(entry.node, load.get(entry.node) + 1);
		}
		let best = ids[0];
		let bestLoad = load.get(best);
		let bestHash = fnv1aHash(`${tenantId}::${best}`);
		for (const id of ids.slice(1)) {
			const count = load.get(id);
			const hash = fnv1aHash(`${tenantId}::${id}`);
			if (count < bestLoad || (count === bestLoad && hash < bestHash)) {
				best = id;
				bestLoad = count;
				bestHash = hash;
			}
		}
		return best;
	}

	/**
	 * Resolve the machine and position for a tenant. Creates the assignment on
	 * first contact. During a migration the tenant still routes to the old owner
	 * until the handoff is committed, so traffic is not interrupted.
	 *
	 * @param {string} tenantId
	 * @returns {Promise<{tenantId:string, node:string, epoch:number, offset:number, phase:string, entry:Object}>}
	 */
	async route(tenantId) {
		const id = String(tenantId);
		const snapshot = await this.table.snapshot();
		const existing = snapshot.tenants[id];
		if (existing && existing.node) {
			return {
				tenantId: id,
				node: existing.node,
				epoch: existing.epoch,
				offset: existing.offset,
				phase: existing.phase,
				entry: existing
			};
		}
		const assigned = await this.assignTenant(id);
		return {
			tenantId: id,
			node: assigned.node,
			epoch: assigned.epoch,
			offset: assigned.offset,
			phase: assigned.phase,
			entry: assigned
		};
	}

	/**
	 * Assign a tenant to a specific node, or place it on a stable hash node when
	 * `targetNodeId` is omitted. An existing assignment to an alive node is kept
	 * (tenant affinity). Reassigning bumps the fencing epoch.
	 *
	 * @param {string} tenantId
	 * @param {string} [targetNodeId]
	 * @returns {Promise<Object>} normalized tenant entry
	 */
	async assignTenant(tenantId, targetNodeId = null) {
		const id = String(tenantId);
		return this.table.mutate(draft => {
			const existing = draft.tenants[id];
			if (
				existing &&
				existing.node &&
				!targetNodeId &&
				draft.nodes[existing.node]?.status !== "dead"
			) {
				return _.cloneDeep(existing);
			}
			const aliveIds = this.aliveNodeIds(draft);
			const nodeId =
				targetNodeId || this.pickNodeId(id, aliveIds.length > 0 ? aliveIds : [this.nodeId]);
			if (draft.nodes[nodeId]) draft.nodes[nodeId].status = "alive";

			if (existing) {
				existing.node = nodeId;
				existing.epoch = toNonNegativeInt(existing.epoch, 0) + 1;
				existing.phase = "assigned";
				existing.migration = null;
				existing.leaseUntil = 0;
				existing.leaseToken = "";
				existing.updatedAt = this.now();
				return _.cloneDeep(existing);
			}
			draft.tenants[id] = normalizeTenantEntry(id, { node: nodeId, epoch: 1 }, this.now());
			return _.cloneDeep(draft.tenants[id]);
		});
	}

	/**
	 * Fail over every tenant currently owned by a lost machine to alive nodes.
	 * The whole reassignment is one atomic table mutation; every moved tenant
	 * gets a fresh fencing epoch and its offset is untouched (processing resumes
	 * from the persisted position).
	 *
	 * @param {string} deadNodeId
	 * @returns {Promise<{deadNodeId:string, moved:Array<Object>}>}
	 */
	async failoverNode(deadNodeId) {
		return this.table.mutate(draft => {
			if (draft.nodes[deadNodeId]) {
				draft.nodes[deadNodeId].status = "dead";
				draft.nodes[deadNodeId].lastSeenAt = this.now();
			}
			const aliveIds = this.aliveNodeIds(draft).filter(nodeId => nodeId !== deadNodeId);
			const moved = [];
			for (const entry of Object.values(draft.tenants)) {
				if (entry.node !== deadNodeId) continue;
				const target = this.chooseReplacement(entry.id, aliveIds, draft);
				entry.node = target;
				entry.epoch = toNonNegativeInt(entry.epoch, 0) + 1;
				entry.phase = "assigned";
				entry.migration = null;
				entry.leaseUntil = 0;
				entry.leaseToken = "";
				entry.updatedAt = this.now();
				moved.push({
					tenantId: entry.id,
					from: deadNodeId,
					to: target,
					epoch: entry.epoch,
					offset: entry.offset
				});
			}
			return { deadNodeId, moved };
		});
	}

	/**
	 * Re-validate leases for tenants still assigned to `nodeId` after a restart.
	 * @param {string} [nodeId]
	 * @returns {Promise<Array<{tenantId:string, offset:number, epoch:number}>>}
	 */
	async reclaim(nodeId = this.nodeId) {
		const snapshot = await this.table.snapshot();
		const owned = Object.values(snapshot.tenants)
			.filter(entry => entry.node === nodeId)
			.map(entry => ({ tenantId: entry.id, offset: entry.offset, epoch: entry.epoch }));
		if (owned.length === 0) return owned;
		await this.table.mutate(draft => {
			const expiresAt = this.now() + this.options.leaseTtl;
			for (const entry of Object.values(draft.tenants)) {
				if (entry.node !== nodeId) continue;
				entry.leaseUntil = expiresAt;
				if (!entry.leaseToken) entry.leaseToken = crypto.randomBytes(12).toString("hex");
			}
		});
		return owned;
	}

	/** Acquire (or refresh) the ownership lease for a tenant on this node. */
	async acquireLease(tenantId) {
		const id = String(tenantId);
		return this.table.mutate(draft => {
			const entry = draft.tenants[id];
			if (!entry)
				throw new TenantGatewayError(`Cannot acquire lease for unknown tenant "${id}".`);
			if (entry.node !== this.nodeId) {
				throw new NotTenantOwnerError(id, entry.node, this.nodeId);
			}
			const token = crypto.randomBytes(12).toString("hex");
			const lease = {
				tenantId: id,
				node: this.nodeId,
				epoch: entry.epoch,
				token,
				expiresAt: this.now() + this.options.leaseTtl
			};
			entry.leaseToken = token;
			entry.leaseUntil = lease.expiresAt;
			entry.updatedAt = this.now();
			return lease;
		});
	}

	/** Renew heartbeats and leases for all tenants owned by this node. */
	async renew() {
		return this.table.mutate(draft => {
			const expiresAt = this.now() + this.options.leaseTtl;
			const renewed = [];
			for (const entry of Object.values(draft.tenants)) {
				if (entry.node !== this.nodeId || entry.phase !== "assigned") continue;
				entry.leaseUntil = expiresAt;
				if (!entry.leaseToken) entry.leaseToken = crypto.randomBytes(12).toString("hex");
				renewed.push(entry.id);
			}
			if (draft.nodes[this.nodeId]) {
				draft.nodes[this.nodeId].status = "alive";
				draft.nodes[this.nodeId].lastSeenAt = this.now();
			}
			return { nodeId: this.nodeId, renewed };
		});
	}

	/**
	 * Commit a processed record offset. The commit is accepted only when the
	 * lease epoch matches the current table epoch (fencing) and the offset moves
	 * forward; replaying an already committed offset is an idempotent no-op.
	 *
	 * @param {string} tenantId
	 * @param {number} offset
	 * @param {{epoch:number, token?:string}|number} lease
	 * @returns {Promise<{tenantId:string, offset:number, committed:boolean, reason?:string, epoch:number}>}
	 */
	async commitOffset(tenantId, offset, lease) {
		const id = String(tenantId);
		const seq = toNonNegativeInt(offset, -1);
		if (seq < 0) throw new TenantGatewayError(`Invalid offset "${offset}" for tenant "${id}".`);
		const epoch = Number(isObject(lease) ? lease.epoch : lease);
		const token = isObject(lease) ? lease.token : null;

		return this.table.mutate(draft => {
			const entry = draft.tenants[id];
			if (!entry)
				throw new TenantGatewayError(`Cannot commit offset for unknown tenant "${id}".`);
			if (!Number.isFinite(epoch) || entry.epoch !== epoch) {
				throw new StaleLeaseError(id, {
					expectedEpoch: entry.epoch,
					actualEpoch: Number.isFinite(epoch) ? epoch : NaN,
					ownerNode: entry.node,
					nodeId: this.nodeId
				});
			}
			if (token && entry.leaseToken && token !== entry.leaseToken) {
				throw new StaleLeaseError(id, {
					expectedEpoch: entry.epoch,
					actualEpoch: epoch,
					ownerNode: entry.node,
					nodeId: this.nodeId
				});
			}
			if (seq <= entry.offset) {
				return {
					tenantId: id,
					offset: entry.offset,
					committed: false,
					reason: "duplicate",
					epoch
				};
			}
			entry.offset = seq;
			entry.processed = toNonNegativeInt(entry.processed, 0) + 1;
			entry.updatedAt = this.now();
			return { tenantId: id, offset: seq, committed: true, epoch };
		});
	}

	/** @param {string} tenantId @returns {Promise<number>} committed offset (0 when unknown) */
	async getOffset(tenantId) {
		const snapshot = await this.table.snapshot();
		return snapshot.tenants[String(tenantId)]?.offset ?? 0;
	}

	/** Read the shared key-value bag for a tenant (the same state every node sees). */
	async getTenantState(tenantId) {
		const snapshot = await this.table.snapshot();
		return _.cloneDeep(snapshot.tenants[String(tenantId)]?.kv ?? {});
	}

	/**
	 * Merge a patch into the tenant's shared key-value bag. Fenced by epoch so a
	 * retired owner cannot overwrite state after a handoff.
	 * @param {string} tenantId
	 * @param {Object} patch
	 * @param {{epoch:number, token?:string}|number} lease
	 */
	async setTenantState(tenantId, patch, lease) {
		const id = String(tenantId);
		const epoch = Number(isObject(lease) ? lease.epoch : lease);
		return this.table.mutate(draft => {
			const entry = draft.tenants[id];
			if (!entry)
				throw new TenantGatewayError(`Cannot update state for unknown tenant "${id}".`);
			if (entry.epoch !== epoch) {
				throw new StaleLeaseError(id, {
					expectedEpoch: entry.epoch,
					actualEpoch: epoch,
					ownerNode: entry.node,
					nodeId: this.nodeId
				});
			}
			entry.kv = { ...(entry.kv || {}), ...(patch || {}) };
			entry.updatedAt = this.now();
			return _.cloneDeep(entry.kv);
		});
	}

	/**
	 * Run `task` serialized per tenant so records of one tenant are processed in
	 * order and offset commits stay contiguous.
	 * @param {string} tenantId
	 * @param {Function} task
	 * @returns {Promise<*>}
	 */
	_runSerialized(tenantId, task) {
		const id = String(tenantId);
		const previous = this._queues.get(id) || Promise.resolve();
		const current = previous.then(task);
		const tracked = current.finally(() => {
			if (this._queues.get(id) === tracked) this._queues.delete(id);
		});
		this._queues.set(id, tracked);
		return tracked;
	}

	_trackInflight(tenantId, promise) {
		const id = String(tenantId);
		let set = this._inflight.get(id);
		if (!set) {
			set = new Set();
			this._inflight.set(id, set);
		}
		set.add(promise);
		// Attach both reactions so the cleanup derivative never becomes an
		// unhandled rejection when the tracked processing promise rejects
		// (e.g. an expected NotTenantOwnerError from a fenced route).
		const settle = () => {
			set.delete(promise);
			if (set.size === 0) this._inflight.delete(id);
		};
		promise.then(settle, settle);
	}

	/**
	 * Wait for all in-flight processing of a tenant to settle. Used by migration
	 * handoff so the old owner finishes (and commits) its records before the
	 * ownership epoch flips.
	 * @param {string} tenantId
	 * @param {{timeoutMs?:number}} [opts]
	 */
	async drainTenant(tenantId, opts = {}) {
		const id = String(tenantId);
		const timeoutMs = opts.timeoutMs ?? this.options.drainTimeoutMs;
		const deadline = this.now() + timeoutMs;
		for (;;) {
			const set = this._inflight.get(id);
			if (!set || set.size === 0) return;
			await Promise.allSettled([...set]);
			if (this.now() >= deadline) {
				throw new TenantMigrationError(
					`Drain timed out for tenant "${id}" after ${timeoutMs}ms.`,
					{
						tenantId: id,
						inflight: set.size
					}
				);
			}
		}
	}

	/**
	 * Guarded processing of one tenant record:
	 *  1. resolve the owner/offset from the shared table (and auto-assign);
	 *  2. reject when this node is not the owner;
	 *  3. skip records already committed (replay / redelivery dedupe);
	 *  4. hold a valid lease for the current epoch;
	 *  5. run the handler and commit the offset with the fencing epoch.
	 *
	 * @param {string} tenantId
	 * @param {*} record A number offset, or an object with `offset|seq|position|cursor`.
	 * @param {(record:*, ctx:Object)=>Promise<*>|*} handler
	 * @param {{offsetKey?:string}} [opts]
	 * @returns {Promise<{skipped?:boolean, committed?:boolean, offset:number, result?:*, lease?:Object}>}
	 */
	async processRecord(tenantId, record, handler, opts = {}) {
		const id = String(tenantId);
		const seq = extractRecordOffset(record, opts.offsetKey);
		if (seq === null) {
			throw new TenantGatewayError(
				`Record for tenant "${id}" is missing a numeric offset/sequence.`
			);
		}

		const run = this._runSerialized(id, async () => {
			const routeInfo = await this.route(id);
			if (routeInfo.node !== this.nodeId) {
				throw new NotTenantOwnerError(id, routeInfo.node, this.nodeId);
			}

			const snapshot = await this.table.snapshot();
			const entry = snapshot.tenants[id];
			if (entry && seq <= entry.offset) {
				return { skipped: true, reason: "already-committed", offset: entry.offset };
			}

			let lease = this._leaseCache.get(id);
			if (!lease || lease.epoch !== routeInfo.epoch || lease.expiresAt <= this.now()) {
				lease = await this.acquireLease(id);
				this._leaseCache.set(id, lease);
			}

			const result = await handler(record, {
				tenantId: id,
				offset: seq,
				lease,
				gateway: this
			});
			const commit = await this.commitOffset(id, seq, {
				epoch: lease.epoch,
				token: lease.token
			});
			return { ...commit, result };
		});

		this._trackInflight(id, run);
		return run;
	}

	/**
	 * Begin a graceful migration of a tenant to another alive node. The tenant
	 * keeps routing to the current owner while the handoff is in progress.
	 * @param {string} tenantId
	 * @param {string} [targetNodeId]
	 * @returns {Promise<Object>} migration descriptor stored in the table
	 */
	async beginMigration(tenantId, targetNodeId = null) {
		const id = String(tenantId);
		const snapshot = await this.table.snapshot();
		const entry = snapshot.tenants[id];
		if (!entry) throw new TenantGatewayError(`Cannot migrate unknown tenant "${id}".`);
		if (entry.node !== this.nodeId) throw new NotTenantOwnerError(id, entry.node, this.nodeId);

		const aliveIds = this.aliveNodeIds(snapshot);
		const target =
			targetNodeId ||
			this.pickNodeId(
				id,
				aliveIds.filter(nodeId => nodeId !== this.nodeId)
			);
		if (target === this.nodeId) {
			throw new TenantMigrationError(`Tenant "${id}" is already hosted by "${this.nodeId}".`);
		}
		if (snapshot.nodes[target]?.status === "dead") {
			throw new TenantMigrationError(
				`Migration target "${target}" for tenant "${id}" is marked dead.`
			);
		}

		return this.table.mutate(draft => {
			const current = draft.tenants[id];
			current.phase = "migrating";
			current.migration = {
				from: this.nodeId,
				to: target,
				epoch: current.epoch,
				startedAt: this.now()
			};
			current.updatedAt = this.now();
			return _.cloneDeep(current.migration);
		});
	}

	/**
	 * Perform a graceful migration: mark the handoff, wait for local in-flight
	 * records to drain (and an optional external drain hook), then flip the
	 * owner and bump the fencing epoch in one atomic table update. The new owner
	 * resumes from the committed offset; the old owner's late writes are fenced.
	 *
	 * @param {string} tenantId
	 * @param {string} [targetNodeId]
	 * @param {{drain?:boolean, drainTimeoutMs?:number, beforeComplete?:Function}} [options]
	 * @returns {Promise<{tenantId:string, from:string, to:string, epoch:number, offset:number}>}
	 */
	async migrateTenant(tenantId, targetNodeId = null, options = {}) {
		const id = String(tenantId);
		const migration = await this.beginMigration(id, targetNodeId);
		this._draining.add(id);
		try {
			if (options.drain !== false) {
				await this.drainTenant(id, {
					timeoutMs: options.drainTimeoutMs ?? this.options.drainTimeoutMs
				});
			}
			if (isFunction(options.beforeComplete)) await options.beforeComplete();

			return await this.table.mutate(draft => {
				const entry = draft.tenants[id];
				if (!entry || entry.node !== this.nodeId) {
					throw new TenantMigrationError(
						`Ownership of tenant "${id}" changed before migration completed.`
					);
				}
				if (!entry.migration || entry.migration.to !== migration.to) {
					throw new TenantMigrationError(
						`Migration descriptor for tenant "${id}" is missing or changed.`
					);
				}
				const committedOffset = entry.offset;
				entry.node = migration.to;
				entry.epoch = toNonNegativeInt(entry.epoch, 0) + 1;
				entry.phase = "assigned";
				entry.migration = null;
				entry.leaseUntil = 0;
				entry.leaseToken = "";
				entry.updatedAt = this.now();
				this._leaseCache.delete(id);
				return {
					tenantId: id,
					from: this.nodeId,
					to: migration.to,
					epoch: entry.epoch,
					offset: committedOffset
				};
			});
		} finally {
			this._draining.delete(id);
		}
	}
}

function isObject(value) {
	return value !== null && typeof value === "object";
}

/**
 * Extract the sequence/offset from a record.
 * @param {*} record
 * @param {string} [offsetKey]
 * @returns {number|null}
 */
function extractRecordOffset(record, offsetKey) {
	if (typeof record === "number") return Number.isFinite(record) ? record : null;
	if (!isObject(record)) return null;
	const keys = offsetKey
		? [offsetKey]
		: ["offset", "committedOffset", "seq", "sequence", "position", "cursor"];
	for (const key of keys) {
		if (record[key] !== undefined && record[key] !== null && record[key] !== "") {
			const n = Number(record[key]);
			if (Number.isFinite(n)) return n;
		}
		return null;
	}
	return null;
}

/**
 * Moleculer middleware factory.
 *
 * Broker options:
 * ```js
 * new ServiceBroker({
 *   tenantGateway: {
 *     tablePath: "/shared/tenant-table.json", // or `store`/`table`
 *     nodeId: "gateway-1",                    // defaults to broker.nodeID
 *     tenantKey: "tenantId",                  // params path, "#meta.foo" or function
 *     offsetKey: "offset",                    // params path carrying the record position
 *     enabled: true,                          // govern every local action
 *     actions: ["orders.process", /^ingest\./],// optional action allow-list
 *     leaseTtl: 10000,
 *     renewInterval: 5000
 *   },
 *   middlewares: ["TenantGateway"]
 * });
 * ```
 *
 * Individual actions can opt in with `action.tenantGateway = true` or an
 * options object `{ tenantKey, offsetKey, strict }`.
 *
 * @param {import("../service-broker")} broker
 * @returns {Object} middleware definition
 */
function tenantGatewayMiddleware(broker) {
	const brokerOptions = (broker && broker.options && broker.options.tenantGateway) || {};
	/** @type {TenantGateway|null} */
	let gateway = null;

	function getGateway() {
		if (!gateway) {
			gateway = new TenantGateway({
				...brokerOptions,
				broker,
				nodeId: brokerOptions.nodeId || (broker && broker.nodeID)
			});
			if (broker) broker.tenantGateway = gateway;
		}
		return gateway;
	}

	function extractKey(ctx, key) {
		if (!key) return null;
		if (isFunction(key)) return key(ctx);
		if (isString(key) && key.startsWith("#")) return _.get(ctx.meta, key.slice(1));
		return _.get(ctx.params, key);
	}

	function actionMatches(actionName, patterns) {
		if (!Array.isArray(patterns) || patterns.length === 0) return false;
		return patterns.some(pattern => {
			if (isString(pattern)) return pattern === actionName;
			if (pattern instanceof RegExp) return pattern.test(actionName);
			return false;
		});
	}

	async function forwardToOwner(action, ctx, ownerNode) {
		return broker.call(action.name, ctx.params, { nodeID: ownerNode, meta: ctx.meta });
	}

	return {
		name: "TenantGateway",

		async started() {
			if (brokerOptions.autoStart !== false) await getGateway().start();
		},

		async stopped() {
			if (gateway) await gateway.stop();
		},

		localAction(next, action) {
			const actionOverride = action.tenantGateway;
			if (actionOverride === false) return next;
			const actionCfg = isObject(actionOverride) ? actionOverride : brokerOptions;
			const governed =
				Boolean(actionOverride) ||
				brokerOptions.enabled === true ||
				actionMatches(action.name, brokerOptions.actions);
			if (!governed) return next;

			const tenantKey = actionCfg.tenantKey || brokerOptions.tenantKey || "tenantId";
			const offsetKey = actionCfg.offsetKey || brokerOptions.offsetKey || "offset";
			const strict = actionCfg.strict ?? brokerOptions.strict ?? false;

			return async function tenantGatewayAction(ctx) {
				const tenantId = extractKey(ctx, tenantKey);
				if (tenantId === null || tenantId === undefined || tenantId === "") {
					if (strict) {
						throw new TenantGatewayError(
							`Missing tenant key "${tenantKey}" in action "${action.name}".`
						);
					}
					return next(ctx);
				}

				const id = String(tenantId);
				const gw = getGateway();
				const offsetValue = extractKey(ctx, offsetKey);
				const offset =
					offsetValue !== null && offsetValue !== undefined && offsetValue !== ""
						? Number(offsetValue)
						: null;

				try {
					if (offset !== null && Number.isFinite(offset)) {
						const result = await gw.processRecord(id, { offset }, () => next(ctx), {
							offsetKey: null
						});
						if (result.skipped) {
							return { tenantId: id, offset: result.offset, deduplicated: true };
						}
						return result.result;
					}

					const routeInfo = await gw.route(id);
					if (routeInfo.node !== gw.nodeId) {
						return forwardToOwner(action, ctx, routeInfo.node);
					}
					await gw.acquireLease(id).catch(() => {});
					return next(ctx);
				} catch (error) {
					if (error instanceof NotTenantOwnerError || error instanceof StaleLeaseError) {
						const fresh = await gw.route(id).catch(() => null);
						const owner = fresh?.node || error.ownerNode;
						if (owner && owner !== gw.nodeId) {
							return forwardToOwner(action, ctx, owner);
						}
					}
					throw error;
				}
			};
		}
	};
}

module.exports = tenantGatewayMiddleware;
module.exports.TenantGateway = TenantGateway;
module.exports.TenantTable = TenantTable;
module.exports.TableStore = TableStore;
module.exports.MemoryTableStore = MemoryTableStore;
module.exports.FileTableStore = FileTableStore;
module.exports.normalizeTable = normalizeTable;
module.exports.fnv1aHash = fnv1aHash;
module.exports.TenantGatewayError = TenantGatewayError;
module.exports.TenantTableFormatError = TenantTableFormatError;
module.exports.NotTenantOwnerError = NotTenantOwnerError;
module.exports.StaleLeaseError = StaleLeaseError;
module.exports.TenantMigrationError = TenantMigrationError;
