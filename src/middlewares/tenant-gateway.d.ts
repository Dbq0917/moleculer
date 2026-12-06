import type ServiceBroker from "../service-broker";

export interface TenantGatewayNode {
	id: string;
	status: "alive" | "dead";
	startedAt: number;
	lastSeenAt: number;
}

export interface TenantMigrationState {
	from: string;
	to: string;
	epoch: number;
	startedAt: number;
}

export interface TenantEntry {
	id: string;
	node: string | null;
	epoch: number;
	offset: number;
	leaseUntil: number;
	leaseToken: string;
	phase: "assigned" | "migrating";
	migration: TenantMigrationState | null;
	processed: number;
	kv: Record<string, any>;
	updatedAt: number;
}

export interface TenantTableDocument {
	format: string;
	version: number;
	rev: number;
	updatedAt: number;
	nodes: Record<string, TenantGatewayNode>;
	tenants: Record<string, TenantEntry>;
}

export interface TenantLease {
	tenantId: string;
	node: string;
	epoch: number;
	token: string;
	expiresAt: number;
}

export interface TenantRoute {
	tenantId: string;
	node: string;
	epoch: number;
	offset: number;
	phase: "assigned" | "migrating";
	entry: TenantEntry;
}

export interface TenantGatewayOptions {
	nodeId?: string;
	broker?: ServiceBroker;
	tablePath?: string;
	store?: TableStore;
	table?: TenantTable;
	leaseTtl?: number;
	renewInterval?: number;
	lockTimeoutMs?: number;
	lockRetryMs?: number;
	lockStaleMs?: number;
	drainTimeoutMs?: number;
	now?: () => number;
	logger?: {
		debug?: (...args: any[]) => void;
		info?: (...args: any[]) => void;
		warn?: (...args: any[]) => void;
		error?: (...args: any[]) => void;
	};
	placement?: (tenantId: string, nodeIds: string[], draft: TenantTableDocument) => string;
}

export interface TenantGatewayMiddlewareOptions {
	tablePath?: string;
	store?: TableStore;
	table?: TenantTable;
	nodeId?: string;
	tenantKey?: string | ((ctx: any) => any);
	offsetKey?: string;
	enabled?: boolean;
	actions?: Array<string | RegExp>;
	strict?: boolean;
	autoStart?: boolean;
	leaseTtl?: number;
	renewInterval?: number;
	lockTimeoutMs?: number;
	lockRetryMs?: number;
	lockStaleMs?: number;
	drainTimeoutMs?: number;
}

export declare class TenantGatewayError extends Error {
	constructor(message: string, details?: Record<string, any>);
	details?: Record<string, any>;
}

export declare class TenantTableFormatError extends TenantGatewayError {}

export declare class NotTenantOwnerError extends TenantGatewayError {
	tenantId: string;
	ownerNode: string | null;
	nodeId: string;
}

export declare class StaleLeaseError extends TenantGatewayError {
	tenantId: string;
	expectedEpoch: number;
	actualEpoch: number;
}

export declare class TenantMigrationError extends TenantGatewayError {}

export declare class TableStore {
	read(): Promise<any>;
	write(data: any): Promise<void>;
	withLock<T>(producer: () => Promise<T> | T): Promise<T>;
}

export declare class MemoryTableStore extends TableStore {
	data: TenantTableDocument | null;
	constructor(initial?: TenantTableDocument | null);
}

export declare class FileTableStore extends TableStore {
	filePath: string;
	lockDir: string;
	constructor(filePath: string, opts?: {
		lockTimeoutMs?: number;
		lockRetryMs?: number;
		lockStaleMs?: number;
	});
}

export declare class TenantTable {
	store: TableStore;
	data: TenantTableDocument;
	loaded: boolean;
	constructor(store: TableStore, opts?: { now?: () => number });
	load(): Promise<TenantTableDocument>;
	snapshot(): Promise<TenantTableDocument>;
	mutate<T>(producer: (draft: TenantTableDocument) => Promise<T> | T): Promise<T>;
}

export declare class TenantGateway {
	nodeId: string;
	options: TenantGatewayOptions;
	constructor(options?: TenantGatewayOptions);
	start(): Promise<{ nodeId: string; reclaimed: Array<{ tenantId: string; offset: number; epoch: number }> }>;
	stop(): Promise<void>;
	registerNode(nodeId?: string): Promise<TenantGatewayNode>;
	heartbeat(nodeId?: string): Promise<TenantGatewayNode>;
	markNodeDead(nodeId: string): Promise<boolean>;
	reapDeadNodes(maxAgeMs: number): Promise<string[]>;
	aliveNodeIds(snapshot: TenantTableDocument): string[];
	pickNodeId(tenantId: string, nodeIds: string[]): string;
	chooseReplacement(tenantId: string, aliveIds: string[], draft: TenantTableDocument): string;
	route(tenantId: string): Promise<TenantRoute>;
	assignTenant(tenantId: string, targetNodeId?: string | null): Promise<TenantEntry>;
	failoverNode(deadNodeId: string): Promise<{ deadNodeId: string; moved: Array<{
		tenantId: string;
		from: string;
		to: string;
		epoch: number;
		offset: number;
	}> }>;
	reclaim(nodeId?: string): Promise<Array<{ tenantId: string; offset: number; epoch: number }>>;
	acquireLease(tenantId: string): Promise<TenantLease>;
	renew(): Promise<{ nodeId: string; renewed: string[] }>;
	commitOffset(
		tenantId: string,
		offset: number,
		lease: TenantLease | { epoch: number; token?: string } | number
	): Promise<{ tenantId: string; offset: number; committed: boolean; reason?: string; epoch: number }>;
	getOffset(tenantId: string): Promise<number>;
	getTenantState(tenantId: string): Promise<Record<string, any>>;
	setTenantState(
		tenantId: string,
		patch: Record<string, any>,
		lease: TenantLease | { epoch: number; token?: string } | number
	): Promise<Record<string, any>>;
	drainTenant(tenantId: string, opts?: { timeoutMs?: number }): Promise<void>;
	processRecord(
		tenantId: string,
		record: number | { offset?: number; seq?: number; sequence?: number; position?: number; cursor?: number },
		handler: (record: any, ctx: { tenantId: string; offset: number; lease: TenantLease; gateway: TenantGateway }) => Promise<any> | any,
		opts?: { offsetKey?: string }
	): Promise<{ skipped?: boolean; committed?: boolean; offset: number; result?: any; reason?: string }>;
	beginMigration(tenantId: string, targetNodeId?: string | null): Promise<TenantMigrationState>;
	migrateTenant(
		tenantId: string,
		targetNodeId?: string | null,
		options?: { drain?: boolean; drainTimeoutMs?: number; beforeComplete?: () => Promise<void> | void }
	): Promise<{ tenantId: string; from: string; to: string; epoch: number; offset: number }>;
}

export declare function normalizeTable(raw: any, opts?: { now?: number }): TenantTableDocument;
export declare function fnv1aHash(value: string): number;

declare function tenantGatewayMiddleware(broker: ServiceBroker): {
	name: string;
	started(): Promise<void>;
	stopped(): Promise<void>;
	localAction(next: Function, action: any): Function;
};

export default tenantGatewayMiddleware;
