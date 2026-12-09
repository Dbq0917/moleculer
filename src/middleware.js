/*
 * moleculer
 * Copyright (c) 2023 MoleculerJS (https://github.com/moleculerjs/moleculer)
 * MIT Licensed
 */

"use strict";

const _ = require("lodash");
const Middlewares = require("./middlewares");
const { BrokerOptionsError } = require("./errors");
const { cloneDeep, isObject, isFunction, isString } = require("./utils");

/**
 * Import types
 *
 * @typedef {import("./middleware")} MiddlewareClass
 * @typedef {import("./middleware").MiddlewareCallHandlerOptions} MiddlewareCallHandlerOptions
 * @typedef {import("./service").ActionHandler} ActionHandler
 */

/**
 * class MiddlewareHandler
 * @implements {MiddlewareClass}
 */
class MiddlewareHandler {
	constructor(broker) {
		this.broker = broker;

		this.list = [];

		this.registeredHooks = {};

		this.middlewareInterceptors = {};

		this.hookEntries = {};
		this.userHookMethods = {};
		this.middlewareIdentity = new Map();
		this.middlewareObjects = new WeakSet();
		this.factoryCache = new WeakMap();
		this.isolatedContexts = new WeakSet();
		this.hookSequence = 0;
	}

	/**
	 * Register a middleware. The same middleware (by object/function identity or
	 * stable `name`) is registered only once even if it's imported by several modules.
	 *
	 * @param {any} mw
	 * @param {Object=} opts
	 * @param {Boolean=} opts.internal
	 * @returns {void}
	 */
	add(mw, opts = {}) {
		if (!mw) return;

		let internal = opts.internal === true;
		let factoryName = null;

		if (isString(mw)) {
			const found = _.get(Middlewares, mw);
			if (!found)
				throw new BrokerOptionsError(`Invalid built-in middleware type '${mw}'.`, {
					type: mw
				});
			mw = found;
			internal = true;
		}

		if (isFunction(mw)) {
			if (this.factoryCache.has(mw)) return;

			factoryName = mw.name || null;
			const result = mw.call(this.broker, this.broker);
			this.factoryCache.set(mw, result || null);
			mw = result;
		}
		if (!mw) return;

		if (!isObject(mw))
			throw new BrokerOptionsError(
				`Invalid middleware type '${typeof mw}'. Accept only Object or Function.`,
				{ type: typeof mw, value: mw }
			);

		const middlewareName = isString(mw.name) && mw.name.trim() ? mw.name.trim() : null;
		const identity = middlewareName ? `name:${middlewareName}` : null;
		if (this.middlewareObjects.has(mw)) return;
		if (identity && this.middlewareIdentity.has(identity)) return;

		let addedHooks = 0;
		Object.keys(mw).forEach(key => {
			if (isFunction(mw[key])) {
				const entries = this.hookEntries[key] || (this.hookEntries[key] = []);
				const rawFn = mw[key];
				if (entries.some(entry => entry.rawFn === rawFn)) return;

				const handle = isFunction(this.middlewareInterceptors[key])
					? this.middlewareInterceptors[key](mw[key])
					: mw[key];
				entries.push({
					rawFn,
					fn: handle,
					middleware: mw,
					name: middlewareName,
					factoryName,
					internal,
					seq: this.hookSequence++,
					tieBreak: getStableFunctionName(rawFn)
				});
				this.userHookMethods[key] = this.userHookMethods[key] || !internal;
				addedHooks++;
			}
		});

		if (Object.keys(mw).some(key => isFunction(mw[key])) && addedHooks === 0) return;

		if (identity) this.middlewareIdentity.set(identity, mw);
		this.middlewareObjects.add(mw);

		Object.keys(this.hookEntries).forEach(this.rebuildHookOrder, this);

		this.list.push(mw);
	}

	/**
	 * Rebuild the public hook list with a deterministic order.
	 *
	 * User middleware with `order` or `name` is sorted by that stable key,
	 * while anonymous middleware keeps its registration order. Built-in
	 * middleware keeps its predefined internal order.
	 *
	 * @param {String} method
	 * @returns {void}
	 * @private
	 */
	rebuildHookOrder(method) {
		const entries = this.hookEntries[method];
		if (!entries) return;

		entries.sort((a, b) => {
			const ak = getEntryOrderKey(a);
			const bk = getEntryOrderKey(b);
			if (ak < bk) return -1;
			if (ak > bk) return 1;
			return a.seq - b.seq;
		});

		this.registeredHooks[method] = entries.map(entry => entry.fn);
	}

	/**
	 * Check whether a hook method contains user middleware.
	 *
	 * @param {String} method
	 * @returns {Boolean}
	 * @private
	 */
	hasUserHooks(method) {
		return this.userHookMethods[method] === true;
	}

	/**
	 * Isolate the context params before user middleware can modify them.
	 *
	 * @param {Function} handler
	 * @returns {Function}
	 * @private
	 */
	wrapParamsIsolation(handler) {
		const isolatedContexts = this.isolatedContexts;
		const Promise = this.broker.Promise;

		return function isolatedParams(ctx) {
			if (
				ctx &&
				ctx.params !== null &&
				typeof ctx.params === "object" &&
				!isolatedContexts.has(ctx)
			) {
				isolatedContexts.add(ctx);
				ctx.params = cloneDeep(ctx.params);
			}

			try {
				return handler(ctx);
			} catch (err) {
				return Promise.reject(err);
			}
		};
	}

	/**
	 * Wrap a handler
	 *
	 * @param {string} method
	 * @param {Function} handler
	 * @param {Object} def
	 * @returns {Function}
	 * @memberof MiddlewareHandler
	 */
	wrapHandler(method, handler, def) {
		if (this.registeredHooks[method] && this.registeredHooks[method].length) {
			handler = this.registeredHooks[method].reduce((handler, fn) => {
				return fn.call(this.broker, handler, def);
			}, handler);
		}

		if (
			(method === "localAction" || method === "remoteAction") &&
			this.hasUserHooks(method)
		) {
			handler = this.wrapParamsIsolation(handler);
		}

		return handler;
	}

	/**
	 * Call a handler asynchronously in all middlewares
	 *
	 * @param {String} method
	 * @param {Array<any>} args
	 * @param {MiddlewareCallHandlerOptions=} opts
	 * @returns {Promise}
	 * @memberof MiddlewareHandler
	 */
	callHandlers(method, args, opts = {}) {
		if (this.registeredHooks[method] && this.registeredHooks[method].length) {
			const list = opts.reverse
				? Array.from(this.registeredHooks[method]).reverse()
				: this.registeredHooks[method];
			return list.reduce(
				(p, fn) => p.then(() => fn.apply(this.broker, args)),
				this.broker.Promise.resolve()
			);
		}

		return this.broker.Promise.resolve();
	}

	/**
	 * Call a handler synchronously in all middlewares
	 *
	 * @param {String} method
	 * @param {Array<any>} args
	 * @param {MiddlewareCallHandlerOptions=} opts
	 * @returns {Array<any>}
	 * @memberof MiddlewareHandler
	 */
	callSyncHandlers(method, args, opts = {}) {
		if (this.registeredHooks[method] && this.registeredHooks[method].length) {
			const list = opts.reverse
				? Array.from(this.registeredHooks[method]).reverse()
				: this.registeredHooks[method];
			return list.map(fn => fn.apply(this.broker, args));
		}
		return;
	}

	/**
	 * Get count of registered middlewares
	 *
	 * @returns {Number}
	 * @memberof MiddlewareHandler
	 */
	count() {
		return this.list.length;
	}

	/**
	 * Wrap a method
	 *
	 * @param {string} method
	 * @param {Function} handler
	 * @param {any=} bindTo
	 * @param {MiddlewareCallHandlerOptions=} opts
	 * @returns {Function}
	 * @memberof MiddlewareHandler
	 */
	wrapMethod(method, handler, bindTo = this.broker, opts = {}) {
		if (this.registeredHooks[method] && this.registeredHooks[method].length) {
			const list = opts.reverse
				? Array.from(this.registeredHooks[method]).reverse()
				: this.registeredHooks[method];
			handler = list.reduce((next, fn) => fn.call(bindTo, next), handler.bind(bindTo));
		}

		return handler;
	}
}

module.exports = MiddlewareHandler;

/**
 * Return a stable key for a middleware entry.
 *
 * @param {Object} entry
 * @returns {String}
 */
function getEntryOrderKey(entry) {
	if (entry.internal) {
		return `2|${String(entry.seq).padStart(10, "0")}`;
	}

	const order = entry.middleware.order;
	if (order !== undefined && order !== null && (typeof order === "number" || isString(order))) {
		const normalizedOrder =
			typeof order === "number"
				? order.toFixed(6).padStart(14, "0")
				: String(order).padStart(14, "0");
		return `0|${normalizedOrder}|${entry.name || entry.factoryName || ""}|${entry.tieBreak}`;
	}

	const stableName = entry.name || entry.factoryName;
	if (stableName) {
		return `0|${stableName}|${entry.tieBreak}`;
	}

	return `1|${String(entry.seq).padStart(10, "0")}`;
}

/**
 * Create a deterministic tie-breaker from a function source.
 *
 * @param {Function} fn
 * @returns {String}
 */
function getStableFunctionName(fn) {
	if (typeof fn !== "function") return "";
	const source = Function.prototype.toString.call(fn);
	let hash = 2166136261;
	for (let i = 0; i < source.length; i++) {
		hash ^= source.charCodeAt(i);
		hash = Math.imul(hash, 16777619);
	}
	return (hash >>> 0).toString(36);
}

/*
{
    // After broker is created
    created(broker) {
		return;
    },

    // Wrap local action handlers (legacy middleware handler)
    localAction(next, action) {
		return ctx => {
			return next(ctx);
		};
    },

    // Wrap remote action handlers
    remoteAction(next, action) {
		return ctx => {
			return next(ctx);
		};
    },

	// Wrap local event handlers
	localEvent(next, event) {
		return (payload, sender, event) => {
			return next(payload, sender, event);
		};
	},

    // Wrap local method handlers
    localMethod(next, method) {
		return () => {
			return next(...arguments);
		};
	},

	// Wrap broker.createService method
	createService(next) {
		return (schema, schemaMods) => {
			return next(schema, schemaMods);
		};
	},

	// Wrap broker.registerLocalService method
	registerLocalService(next) {
		return (svc) => {
			return next(svc);
		};
	},

	// Wrap broker.destroyService method
	destroyService(next) {
		return (svc) => {
			return next(svc);
		};
	},

	// Wrap broker.call method
	call(next) {
		return (actionName, params, opts) => {
			return next(actionName, params, opts);
		};
	},

	// Wrap broker.mcall method
	mcall(next) {
		return (def) => {
			return next(def);
		};
	},

    // Wrap broker.emit method
    emit(next) {
		return (event, payload) => {
			return next(event, payload);
		};
    },

    // Wrap broker.broadcast method
    broadcast(next) {
		return (event, payload) => {
			return next(event, payload);
		};
    },

    // Wrap broker.broadcastLocal method
    broadcastLocal(next) {
		return (event, payload) => {
			return next(event, payload);
		};
    },

	// While a new local service creating (after mixins are mixed)
	serviceCreating(service, schema) {
		return;
	},

	// After a new local service created
	serviceCreated(service) {
		return;
	},

	// Before a local service started
	serviceStarting(service) {
		return Promise.resolve();
	},

	// After a local service started
	serviceStarted(service) {
		return Promise.resolve();
	},

	// Before a local service stopping
	serviceStopping(service) {
		return Promise.resolve();
	},

	// After a local service stopped
	serviceStopped(service) {
		return Promise.resolve();
	},

    // Before broker starting
    starting(broker) {
		return Promise.resolve();
    },

    // After broker started
    started(broker) {
		return Promise.resolve();
    },

    // Before broker stopping
    stopping(broker) {
		return Promise.resolve();
    },

    // After broker stopped
    stopped(broker) {
		return Promise.resolve();
    },

	// When transit publishing a packet
	transitPublish(next) {
		return (packet) => {
			return next(packet);
		};
	},

	// When transit receives & handles a packet
	transitMessageHandler(next) {
		return (cmd, packet) => {
			return next(cmd, packet);
		};
	},

	// When transporter send data
	transporterSend(next) {
		return (topic, data, meta) => {
			return next(topic, data, meta);
		};
	},

	// When transporter received data
	transporterReceive(next) {
		return (cmd, data, s) => {
			return next(cmd, data, s);
		};
	},

	// When transporter received data
	newLogEntry(type, args, bindings) {
		// Do something
	}
}

*/
