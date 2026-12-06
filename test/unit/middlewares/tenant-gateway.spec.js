/*
 * Moleculer
 * Copyright (c) 2026 MoleculerJS (https://github.com/moleculerjs/moleculer)
 * MIT Licensed
 */

"use strict";

const fs = require("fs");
const os = require("os");
const path = require("path");

const ServiceBroker = require("../../../src/service-broker");
const Middlewares = require("../../../src/middlewares");
const tenantGatewayMiddleware = require("../../../src/middlewares/tenant-gateway");
const {
	TenantGateway,
	MemoryTableStore,
	normalizeTable,
	TenantTableFormatError,
	NotTenantOwnerError,
	StaleLeaseError
} = tenantGatewayMiddleware;

jest.setTimeout(120000);

function createTempDir(prefix = "tenant-gw-") {
	return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

function tableFileIn(dir, name = "tenant-table.json") {
	return path.join(dir, name);
}

function createGateway(nodeId, tablePath, extra = {}) {
	return new TenantGateway({
		nodeId,
		tablePath,
		renewInterval: 0,
		leaseTtl: 60 * 60 * 1000,
		...extra
	});
}

async function startCluster(nodeIds, tablePath) {
	const gateways = new Map();
	for (const nodeId of nodeIds) {
		const gw = createGateway(nodeId, tablePath);
		await gw.start();
		gateways.set(nodeId, gw);
	}
	return gateways;
}

function reconcileRecords(dispatchedKeys, handledKeys) {
	const expected = new Set(dispatchedKeys);
	const seen = new Set(handledKeys);
	return {
		total: dispatchedKeys.length,
		processed: handledKeys.length,
		unique: seen.size,
		duplicates: handledKeys.length - seen.size,
		missing: [...expected].filter(key => !seen.has(key)).length,
		extra: [...seen].filter(key => !expected.has(key)).length
	};
}

describe("TenantGateway middleware", () => {
	it("is registered as a built-in middleware", () => {
		expect(typeof Middlewares.TenantGateway).toBe("function");
		expect(Middlewares.TenantGateway).toBe(tenantGatewayMiddleware);
	});

	describe("legacy table migration", () => {
		it("reads the oldest plain tenant -> machine map and fills defaults", () => {
			const table = normalizeTable({ t1: "gw-a", t2: "gw-b" });
			expect(table.version).toBe(2);
			expect(Object.keys(table.tenants).sort()).toEqual(["t1", "t2"]);
			expect(table.tenants.t1.node).toBe("gw-a");
			expect(table.tenants.t1.offset).toBe(0);
			expect(table.tenants.t1.epoch).toBe(0);
			expect(table.tenants.t1.phase).toBe("assigned");
			expect(table.tenants.t1.leaseUntil).toBe(0);
			expect(table.tenants.t1.kv).toEqual({});
			expect(table.tenants.t2.node).toBe("gw-b");
		});

		it("reads v1 documents with legacy field names and missing items", () => {
			const table = normalizeTable({
				version: 1,
				tenants: {
					old1: "gw-x",
					old2: { machine: "gw-y", position: 40, epoch: 2, token: "tok-2" },
					old3: { owner: "gw-z", cursor: 7 }
				}
			});
			expect(table.tenants.old1).toMatchObject({
				node: "gw-x",
				offset: 0,
				epoch: 0,
				leaseToken: ""
			});
			expect(table.tenants.old2).toMatchObject({
				node: "gw-y",
				offset: 40,
				epoch: 2,
				leaseToken: "tok-2"
			});
			expect(table.tenants.old3).toMatchObject({ node: "gw-z", offset: 7, epoch: 0 });
		});

		it("reads array row tables and JSON strings", () => {
			const rows = [
				{ tenant: "a", machine: "n1", seq: 3 },
				{ tenantId: "b", node: "n2", offset: 9 }
			];
			const fromArray = normalizeTable(rows);
			expect(fromArray.tenants.a).toMatchObject({ node: "n1", offset: 3 });
			expect(fromArray.tenants.b).toMatchObject({ node: "n2", offset: 9 });

			const fromString = normalizeTable(JSON.stringify({ assignments: { c: "n3" } }));
			expect(fromString.tenants.c.node).toBe("n3");
		});

		it("defaults an empty or missing table to a usable v2 document", () => {
			expect(normalizeTable(null).version).toBe(2);
			expect(normalizeTable("").tenants).toEqual({});
			expect(normalizeTable({ version: 2 }).nodes).toEqual({});
			expect(normalizeTable({ version: 2 }).tenants).toEqual({});
		});

		it("refuses to silently reset a corrupt table file", () => {
			expect(() => normalizeTable("{not-json")).toThrow(TenantTableFormatError);
		});

		it("loads an old file through the gateway and resumes its offset", async () => {
			const dir = createTempDir();
			const file = tableFileIn(dir);
			fs.writeFileSync(
				file,
				JSON.stringify({
					tenants: {
						"legacy-one": "old-machine",
						"legacy-two": { owner: "old-machine", position: 40 }
					}
				})
			);

			const oldMachine = createGateway("old-machine", file);
			const started = await oldMachine.start();
			expect(started.reclaimed.map(item => item.tenantId).sort()).toEqual([
				"legacy-one",
				"legacy-two"
			]);
			expect(await oldMachine.getOffset("legacy-two")).toBe(40);

			const handled = [];
			await oldMachine.processRecord("legacy-two", { offset: 41 }, async record =>
				handled.push(record.offset)
			);
			expect(handled).toEqual([41]);
			expect(await oldMachine.getOffset("legacy-two")).toBe(41);

			await oldMachine.stop();
			fs.rmSync(dir, { recursive: true, force: true });
		});
	});

	describe("shared table and stable affinity", () => {
		let dir;
		let file;
		let gateways;

		beforeEach(async () => {
			dir = createTempDir();
			file = tableFileIn(dir);
			gateways = await startCluster(["gw-a", "gw-b"], file);
		});

		afterEach(async () => {
			for (const gw of gateways.values()) await gw.stop();
			fs.rmSync(dir, { recursive: true, force: true });
		});

		it("keeps every request of a tenant on the same machine across repeated calls", async () => {
			const first = await gateways.get("gw-a").route("acme");
			expect(["gw-a", "gw-b"]).toContain(first.node);

			for (let i = 0; i < 20; i++) {
				const viaA = await gateways.get("gw-a").route("acme");
				const viaB = await gateways.get("gw-b").route("acme");
				expect(viaA.node).toBe(first.node);
				expect(viaB.node).toBe(first.node);
			}
		});

		it("lets both machines observe assignments and offsets written by either side", async () => {
			await gateways.get("gw-a").assignTenant("shared-1", "gw-a");
			await gateways.get("gw-a").commitOffset("shared-1", 12, { epoch: 1 });

			const snapshotByB = await gateways.get("gw-b").table.snapshot();
			expect(snapshotByB.tenants["shared-1"]).toMatchObject({
				node: "gw-a",
				offset: 12,
				epoch: 1
			});

			const routeByB = await gateways.get("gw-b").route("shared-1");
			expect(routeByB.node).toBe("gw-a");
			expect(routeByB.offset).toBe(12);
		});

		it("places new tenants deterministically from the shared membership", async () => {
			const placements = new Set();
			for (let i = 0; i < 24; i++) {
				const routeInfo = await gateways.get("gw-b").route(`new-tenant-${i}`);
				placements.add(routeInfo.node);
			}
			expect(placements.size).toBeGreaterThan(1);
			for (let i = 0; i < 24; i++) {
				const again = await gateways.get("gw-a").route(`new-tenant-${i}`);
				expect(["gw-a", "gw-b"]).toContain(again.node);
			}
		});

		it("creates missing parent directories for the table file", async () => {
			const root = createTempDir();
			const nestedFile = path.join(root, "deep", "nested", "table.json");
			const gw = createGateway("gw-nested", nestedFile);
			await gw.start();
			await gw.assignTenant("nested-tenant", "gw-nested");
			expect(fs.existsSync(nestedFile)).toBe(true);
			expect(await gw.getOffset("nested-tenant")).toBe(0);
			await gw.stop();
			fs.rmSync(root, { recursive: true, force: true });
		});
	});

	describe("restart recovery", () => {
		it("reclaims the previous tenants and continues offsets instead of restarting from zero", async () => {
			const dir = createTempDir();
			const file = tableFileIn(dir);
			const tenantCount = 12;
			const offsets = {};

			const firstRun = createGateway("gw-a", file);
			await firstRun.start();
			for (let i = 0; i < tenantCount; i++) {
				const tenantId = `restart-tenant-${String(i).padStart(2, "0")}`;
				await firstRun.assignTenant(tenantId, "gw-a");
				const offset = 100 + i * 7;
				offsets[tenantId] = offset;
				await firstRun.commitOffset(tenantId, offset, 1);
			}
			await firstRun.stop();

			const restarted = createGateway("gw-a", file);
			const started = await restarted.start();
			expect(started.reclaimed).toHaveLength(tenantCount);
			for (const item of started.reclaimed) {
				expect(item.offset).toBe(offsets[item.tenantId]);
			}

			const tenantId = "restart-tenant-00";
			const nextOffset = offsets[tenantId] + 1;
			const handled = [];
			await restarted.processRecord(tenantId, { offset: nextOffset }, async record =>
				handled.push(record.offset)
			);
			expect(handled).toEqual([nextOffset]);
			expect(await restarted.getOffset(tenantId)).toBe(nextOffset);

			const otherMachine = createGateway("gw-z", file);
			const otherStart = await otherMachine.start();
			expect(otherStart.reclaimed).toEqual([]);
			await otherMachine.stop();
			await restarted.stop();
			fs.rmSync(dir, { recursive: true, force: true });
		});
	});

	describe("failover when a machine is lost", () => {
		it("moves every tenant of the dead machine to alive nodes with epoch fencing and preserved offsets", async () => {
			const dir = createTempDir();
			const file = tableFileIn(dir);
			const gateways = await startCluster(["gw-a", "gw-b", "gw-c"], file);

			const tenantCount = 12;
			for (let i = 0; i < tenantCount; i++) {
				const tenantId = `failover-${String(i).padStart(2, "0")}`;
				await gateways.get("gw-a").assignTenant(tenantId, "gw-a");
				await gateways.get("gw-a").commitOffset(tenantId, i + 1, 1);
			}

			await gateways.get("gw-a").stop();
			const failover = await gateways.get("gw-b").failoverNode("gw-a");
			expect(failover.moved).toHaveLength(tenantCount);

			const targets = new Set(failover.moved.map(item => item.to));
			expect(targets).toEqual(new Set(["gw-b", "gw-c"]));
			expect([...targets].every(nodeId => nodeId !== "gw-a")).toBe(true);
			for (const item of failover.moved) {
				expect(item.epoch).toBe(2);
				const index = Number(item.tenantId.slice(-2));
				expect(item.offset).toBe(index + 1);
			}

			const snapshot = await gateways.get("gw-c").table.snapshot();
			expect(snapshot.nodes["gw-a"].status).toBe("dead");
			for (const tenant of Object.values(snapshot.tenants)) {
				expect(["gw-b", "gw-c"]).toContain(tenant.node);
				expect(tenant.epoch).toBe(2);
				expect(tenant.offset).toBeGreaterThan(0);
			}

			const handled = [];
			for (let i = 0; i < tenantCount; i++) {
				const tenantId = `failover-${String(i).padStart(2, "0")}`;
				const routeInfo = await gateways.get("gw-b").route(tenantId);
				const owner = gateways.get(routeInfo.node);
				await owner.processRecord(tenantId, { offset: i + 2 }, async () =>
					handled.push(`${tenantId}:${i + 2}`)
				);
			}
			expect(handled).toHaveLength(tenantCount);

			for (const gw of gateways.values()) await gw.stop();
			fs.rmSync(dir, { recursive: true, force: true });
		});
	});

	describe("graceful migration and fencing", () => {
		it("drains in-flight records before flipping ownership and fences the old owner", async () => {
			const dir = createTempDir();
			const file = tableFileIn(dir);
			const gateways = await startCluster(["gw-a", "gw-b"], file);
			const oldOwner = gateways.get("gw-a");
			const newOwner = gateways.get("gw-b");
			const tenantId = "migrate-me";

			await oldOwner.assignTenant(tenantId, "gw-a");
			await oldOwner.commitOffset(tenantId, 100, 1);

			let resolveSlowRecord;
			const slowRecord = oldOwner.processRecord(
				tenantId,
				{ offset: 101 },
				() =>
					new Promise(resolve => (resolveSlowRecord = () => resolve({ computed: true })))
			);
			await new Promise(resolve => setImmediate(resolve));

			let migrationFinished = false;
			const migration = oldOwner.migrateTenant(tenantId, "gw-b").then(result => {
				migrationFinished = true;
				return result;
			});
			await new Promise(resolve => setTimeout(resolve, 30));
			expect(migrationFinished).toBe(false);

			resolveSlowRecord();
			const migrationResult = await migration;
			await slowRecord;
			expect(migrationResult).toMatchObject({
				tenantId,
				from: "gw-a",
				to: "gw-b",
				epoch: 2,
				offset: 101
			});

			await expect(oldOwner.commitOffset(tenantId, 102, { epoch: 1 })).rejects.toBeInstanceOf(
				StaleLeaseError
			);

			const replay = await newOwner.commitOffset(tenantId, 101, { epoch: 2 });
			expect(replay).toMatchObject({ committed: false, reason: "duplicate", offset: 101 });

			const handled = [];
			for (const seq of [102, 103, 104, 105]) {
				await newOwner.processRecord(tenantId, { offset: seq }, async record =>
					handled.push(record.offset)
				);
			}
			expect(handled).toEqual([102, 103, 104, 105]);
			expect(await newOwner.getOffset(tenantId)).toBe(105);

			const routeOnOld = await oldOwner.route(tenantId);
			expect(routeOnOld.node).toBe("gw-b");
			await expect(
				oldOwner.processRecord(tenantId, { offset: 106 }, async () => undefined)
			).rejects.toBeInstanceOf(NotTenantOwnerError);

			await oldOwner.stop();
			await newOwner.stop();
			fs.rmSync(dir, { recursive: true, force: true });
		});

		it("rejects state writes from a fenced owner", async () => {
			const store = new MemoryTableStore();
			const gwA = new TenantGateway({
				nodeId: "kv-a",
				store,
				renewInterval: 0,
				leaseTtl: 60 * 60 * 1000
			});
			const gwB = new TenantGateway({
				nodeId: "kv-b",
				store,
				renewInterval: 0,
				leaseTtl: 60 * 60 * 1000
			});
			await gwA.start();
			await gwB.start();
			await gwA.assignTenant("kv-tenant", "kv-a");
			const lease = await gwA.acquireLease("kv-tenant");
			await gwA.setTenantState("kv-tenant", { balance: 10 }, lease);
			expect(await gwB.getTenantState("kv-tenant")).toEqual({ balance: 10 });

			const migration = await gwA.migrateTenant("kv-tenant", "kv-b");
			expect(migration.epoch).toBe(2);
			await expect(
				gwA.setTenantState("kv-tenant", { balance: 999 }, { epoch: 1 })
			).rejects.toBeInstanceOf(StaleLeaseError);

			const leaseB = await gwB.acquireLease("kv-tenant");
			await gwB.setTenantState("kv-tenant", { balance: 20 }, leaseB);
			expect(await gwA.getTenantState("kv-tenant")).toEqual({ balance: 20 });

			await gwA.stop();
			await gwB.stop();
		});
	});

	describe("concurrent shared-table updates", () => {
		it("does not lose commits from multiple gateways on the same file", async () => {
			const dir = createTempDir();
			const file = tableFileIn(dir);
			const gateways = await startCluster(["gw-c0", "gw-c1", "gw-c2", "gw-c3"], file);
			const ledger = [];

			await Promise.all(
				[...gateways.values()].map(async (gw, index) => {
					const tenantId = `conc-${index}`;
					await gw.assignTenant(tenantId, gw.nodeId);
					for (let seq = 1; seq <= 100; seq++) {
						await gw.processRecord(tenantId, { offset: seq }, async () => {
							ledger.push(`${tenantId}#${seq}`);
						});
					}
				})
			);

			expect(ledger).toHaveLength(400);
			expect(new Set(ledger).size).toBe(400);
			const snapshot = await gateways.get("gw-c0").table.snapshot();
			for (let i = 0; i < 4; i++) {
				expect(snapshot.tenants[`conc-${i}`].offset).toBe(100);
			}

			for (const gw of gateways.values()) await gw.stop();
			fs.rmSync(dir, { recursive: true, force: true });
		});
	});

	describe("end-to-end reconciliation across failover and migration", () => {
		it("processes all 7200 records exactly once despite restart, failover and migration", async () => {
			const dir = createTempDir();
			const file = tableFileIn(dir);
			const tenantIds = Array.from(
				{ length: 12 },
				(_, i) => `bill-${String(i + 1).padStart(2, "0")}`
			);
			const recordsPerTenant = 600;
			const gateways = await startCluster(["gw-a", "gw-b", "gw-c"], file);

			for (const tenantId of tenantIds) {
				await gateways.get("gw-a").assignTenant(tenantId);
			}

			const handledKeys = [];
			const tenantSum = {};

			async function dispatch(tenantId, seq) {
				const routeInfo = await gateways.get("gw-b").route(tenantId);
				const owner = gateways.get(routeInfo.node);
				expect(owner).toBeDefined();
				await owner.processRecord(tenantId, { offset: seq }, async record => {
					handledKeys.push(`${tenantId}#${record.offset}`);
					tenantSum[tenantId] = (tenantSum[tenantId] || 0) + record.offset;
				});
			}

			for (let seq = 1; seq <= 300; seq++) {
				for (const tenantId of tenantIds) {
					await dispatch(tenantId, seq);
				}
			}

			const beforeFailover = await gateways.get("gw-b").table.snapshot();
			const deadCandidates = tenantIds.filter(
				id => beforeFailover.tenants[id].node === "gw-a"
			);
			await gateways.get("gw-a").stop();
			const failover = await gateways.get("gw-b").failoverNode("gw-a");
			expect(failover.moved.map(item => item.tenantId).sort()).toEqual(deadCandidates.sort());

			const restartedA = createGateway("gw-a", file);
			await restartedA.start();
			gateways.set("gw-a", restartedA);

			const migrationTenant = tenantIds[0];
			const currentRoute = await gateways.get("gw-b").route(migrationTenant);
			const currentOwner = gateways.get(currentRoute.node);
			const migrationTarget = currentRoute.node === "gw-a" ? "gw-b" : "gw-a";
			const migration = await currentOwner.migrateTenant(migrationTenant, migrationTarget);
			expect(migration.to).toBe(migrationTarget);

			for (let seq = 301; seq <= recordsPerTenant; seq++) {
				for (const tenantId of tenantIds) {
					await dispatch(tenantId, seq);
				}
			}

			const expectedKeys = [];
			for (const tenantId of tenantIds) {
				for (let seq = 1; seq <= recordsPerTenant; seq++)
					expectedKeys.push(`${tenantId}#${seq}`);
			}
			const report = reconcileRecords(expectedKeys, handledKeys);
			console.log(`[tenant-gateway] reconciliation report: ${JSON.stringify(report)}`);
			expect(report).toEqual({
				total: 7200,
				processed: 7200,
				unique: 7200,
				duplicates: 0,
				missing: 0,
				extra: 0
			});

			const finalSnapshot = await gateways.get("gw-c").table.snapshot();
			for (const tenantId of tenantIds) {
				expect(finalSnapshot.tenants[tenantId].offset).toBe(recordsPerTenant);
				const keys = handledKeys.filter(key => key.startsWith(`${tenantId}#`));
				expect(keys).toHaveLength(recordsPerTenant);
				expect(new Set(keys).size).toBe(recordsPerTenant);
				const expectedSum = (recordsPerTenant * (recordsPerTenant + 1)) / 2;
				expect(tenantSum[tenantId]).toBe(expectedSum);
			}

			for (const gw of gateways.values()) await gw.stop();
			fs.rmSync(dir, { recursive: true, force: true });
		}, 180000);
	});

	describe("moleculer middleware adapter", () => {
		let dir;
		let file;

		beforeEach(() => {
			dir = createTempDir();
			file = tableFileIn(dir);
		});

		afterEach(() => {
			fs.rmSync(dir, { recursive: true, force: true });
		});

		it("returns the original handler for actions not governed by the middleware", () => {
			const broker = {
				options: {},
				nodeID: "plain-broker",
				logger: { info() {}, warn() {}, error() {}, debug() {} }
			};
			const mw = tenantGatewayMiddleware(broker);
			const handler = jest.fn();
			expect(mw.localAction(handler, { name: "users.get" })).toBe(handler);
		});

		it("routes governed actions, commits the offset and deduplicates replays", async () => {
			const broker = new ServiceBroker({ logger: false });
			broker.options.tenantGateway = {
				tablePath: file,
				nodeId: "mw-a",
				tenantKey: "tenantId",
				offsetKey: "seq",
				renewInterval: 0,
				leaseTtl: 60 * 60 * 1000
			};
			const mw = tenantGatewayMiddleware(broker);
			expect(mw.name).toBe("TenantGateway");
			await mw.started();

			const handler = jest.fn(async ctx => ({ ok: true, seq: ctx.params.seq }));
			const wrapped = mw.localAction(handler, {
				name: "billing.charge",
				tenantGateway: true
			});
			const ctx = { params: { tenantId: "mw-tenant-1", seq: 1 }, meta: {} };

			const result = await wrapped(ctx);
			expect(handler).toHaveBeenCalledTimes(1);
			expect(result).toEqual({ ok: true, seq: 1 });
			expect(await broker.tenantGateway.getOffset("mw-tenant-1")).toBe(1);

			const replay = await wrapped({ params: { tenantId: "mw-tenant-1", seq: 1 }, meta: {} });
			expect(handler).toHaveBeenCalledTimes(1);
			expect(replay).toEqual({ tenantId: "mw-tenant-1", offset: 1, deduplicated: true });

			await mw.stopped();
		});

		it("forwards a governed call to the node that owns the tenant", async () => {
			const owner = createGateway("mw-owner", file);
			await owner.start();
			await owner.assignTenant("mw-fwd", "mw-owner");
			await owner.stop();

			const call = jest.fn(async (actionName, params, opts) => ({
				forwarded: true,
				actionName,
				opts
			}));
			const fakeBroker = {
				options: {
					tenantGateway: {
						tablePath: file,
						nodeId: "mw-caller",
						renewInterval: 0,
						leaseTtl: 60 * 60 * 1000
					}
				},
				nodeID: "mw-caller",
				logger: { info() {}, warn() {}, error() {}, debug() {} },
				call
			};
			const mw = tenantGatewayMiddleware(fakeBroker);
			await mw.started();

			const handler = jest.fn();
			const wrapped = mw.localAction(handler, { name: "orders.create", tenantGateway: true });
			const ctx = { params: { tenantId: "mw-fwd", seq: 5 }, meta: { requestId: "req-1" } };
			const result = await wrapped(ctx);

			expect(handler).not.toHaveBeenCalled();
			expect(call).toHaveBeenCalledTimes(1);
			expect(call).toHaveBeenCalledWith(
				"orders.create",
				ctx.params,
				expect.objectContaining({ nodeID: "mw-owner", meta: ctx.meta })
			);
			expect(result.forwarded).toBe(true);
			await mw.stopped();
		});

		it("governs every action when enabled globally and supports action patterns", async () => {
			const broker = new ServiceBroker({ logger: false });
			broker.options.tenantGateway = {
				tablePath: file,
				nodeId: "mw-global",
				enabled: true,
				tenantKey: "tenant",
				offsetKey: "offset",
				renewInterval: 0
			};
			const mw = tenantGatewayMiddleware(broker);
			await mw.started();
			const handler = jest.fn(async () => "done");
			const wrapped = mw.localAction(handler, { name: "ingest.record" });
			await wrapped({ params: { tenant: "global-t", offset: 3 }, meta: {} });
			expect(handler).toHaveBeenCalledTimes(1);
			expect(await broker.tenantGateway.getOffset("global-t")).toBe(3);
			await mw.stopped();
		});

		it("works through the normal broker middleware list with string registration", async () => {
			const broker = new ServiceBroker({
				logger: false,
				middlewares: ["TenantGateway"],
				tenantGateway: {
					tablePath: file,
					nodeId: "broker-a",
					tenantKey: "tenantId",
					offsetKey: "seq",
					renewInterval: 0,
					leaseTtl: 60 * 60 * 1000
				}
			});
			broker.createService({
				name: "tenant-demo",
				actions: {
					charge: {
						tenantGateway: true,
						handler(ctx) {
							return { charged: ctx.params.seq };
						}
					}
				}
			});

			await broker.start();
			try {
				const first = await broker.call("tenant-demo.charge", {
					tenantId: "broker-tenant",
					seq: 1
				});
				expect(first).toEqual({ charged: 1 });

				const replay = await broker.call("tenant-demo.charge", {
					tenantId: "broker-tenant",
					seq: 1
				});
				expect(replay).toEqual({
					tenantId: "broker-tenant",
					offset: 1,
					deduplicated: true
				});

				expect(await broker.tenantGateway.getOffset("broker-tenant")).toBe(1);
				const onDisk = JSON.parse(fs.readFileSync(file, "utf8"));
				expect(onDisk.version).toBe(2);
				expect(onDisk.tenants["broker-tenant"]).toMatchObject({
					node: "broker-a",
					offset: 1,
					epoch: 1
				});
			} finally {
				await broker.stop();
			}
		});
	});
});
