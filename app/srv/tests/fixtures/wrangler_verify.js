var __defProp = Object.defineProperty
var __getOwnPropNames = Object.getOwnPropertyNames
var __name = (target, value) =>
  __defProp(target, 'name', { value, configurable: true })
var __esm = (fn, res, err) =>
  function __init() {
    if (err) throw err[0]
    try {
      return (fn && (res = (0, fn[__getOwnPropNames(fn)[0]])((fn = 0))), res)
    } catch (e) {
      throw ((err = [e]), e)
    }
  }
var __export = (target, all) => {
  for (var name in all)
    __defProp(target, name, { get: all[name], enumerable: true })
}

// ../../../../.bun/install/cache/.bunx-1001/wrangler@latest/node_modules/unenv/dist/runtime/_internal/utils.mjs
// @__NO_SIDE_EFFECTS__
function createNotImplementedError(name) {
  return new Error(`[unenv] ${name} is not implemented yet!`)
}
// @__NO_SIDE_EFFECTS__
function notImplemented(name) {
  const fn = /* @__PURE__ */ __name(() => {
    throw /* @__PURE__ */ createNotImplementedError(name)
  }, 'fn')
  return Object.assign(fn, { __unenv__: true })
}
var init_utils = __esm({
  '../../../../.bun/install/cache/.bunx-1001/wrangler@latest/node_modules/unenv/dist/runtime/_internal/utils.mjs'() {
    init_virtual_unenv_global_polyfill_cloudflare_unenv_preset_node_process()
    init_performance2()
    __name(createNotImplementedError, 'createNotImplementedError')
    __name(notImplemented, 'notImplemented')
  }
})

// ../../../../.bun/install/cache/.bunx-1001/wrangler@latest/node_modules/unenv/dist/runtime/node/internal/perf_hooks/performance.mjs
var _timeOrigin,
  _performanceNow,
  nodeTiming,
  PerformanceEntry,
  PerformanceMark,
  PerformanceMeasure,
  PerformanceResourceTiming,
  PerformanceObserverEntryList,
  Performance,
  PerformanceObserver,
  performance
var init_performance = __esm({
  '../../../../.bun/install/cache/.bunx-1001/wrangler@latest/node_modules/unenv/dist/runtime/node/internal/perf_hooks/performance.mjs'() {
    init_virtual_unenv_global_polyfill_cloudflare_unenv_preset_node_process()
    init_performance2()
    init_utils()
    _timeOrigin = globalThis.performance?.timeOrigin ?? Date.now()
    _performanceNow = globalThis.performance?.now
      ? globalThis.performance.now.bind(globalThis.performance)
      : () => Date.now() - _timeOrigin
    nodeTiming = {
      name: 'node',
      entryType: 'node',
      startTime: 0,
      duration: 0,
      nodeStart: 0,
      v8Start: 0,
      bootstrapComplete: 0,
      environment: 0,
      loopStart: 0,
      loopExit: 0,
      idleTime: 0,
      uvMetricsInfo: {
        loopCount: 0,
        events: 0,
        eventsWaiting: 0
      },
      detail: void 0,
      toJSON() {
        return this
      }
    }
    PerformanceEntry = class {
      static {
        __name(this, 'PerformanceEntry')
      }
      __unenv__ = true
      detail
      entryType = 'event'
      name
      startTime
      constructor(name, options) {
        this.name = name
        this.startTime = options?.startTime || _performanceNow()
        this.detail = options?.detail
      }
      get duration() {
        return _performanceNow() - this.startTime
      }
      toJSON() {
        return {
          name: this.name,
          entryType: this.entryType,
          startTime: this.startTime,
          duration: this.duration,
          detail: this.detail
        }
      }
    }
    PerformanceMark = class PerformanceMark2 extends PerformanceEntry {
      static {
        __name(this, 'PerformanceMark')
      }
      entryType = 'mark'
      constructor() {
        super(...arguments)
      }
      get duration() {
        return 0
      }
    }
    PerformanceMeasure = class extends PerformanceEntry {
      static {
        __name(this, 'PerformanceMeasure')
      }
      entryType = 'measure'
    }
    PerformanceResourceTiming = class extends PerformanceEntry {
      static {
        __name(this, 'PerformanceResourceTiming')
      }
      entryType = 'resource'
      serverTiming = []
      connectEnd = 0
      connectStart = 0
      decodedBodySize = 0
      domainLookupEnd = 0
      domainLookupStart = 0
      encodedBodySize = 0
      fetchStart = 0
      initiatorType = ''
      name = ''
      nextHopProtocol = ''
      redirectEnd = 0
      redirectStart = 0
      requestStart = 0
      responseEnd = 0
      responseStart = 0
      secureConnectionStart = 0
      startTime = 0
      transferSize = 0
      workerStart = 0
      responseStatus = 0
    }
    PerformanceObserverEntryList = class {
      static {
        __name(this, 'PerformanceObserverEntryList')
      }
      __unenv__ = true
      getEntries() {
        return []
      }
      getEntriesByName(_name, _type) {
        return []
      }
      getEntriesByType(type) {
        return []
      }
    }
    Performance = class {
      static {
        __name(this, 'Performance')
      }
      __unenv__ = true
      timeOrigin = _timeOrigin
      eventCounts = /* @__PURE__ */ new Map()
      _entries = []
      _resourceTimingBufferSize = 0
      navigation = void 0
      timing = void 0
      timerify(_fn, _options) {
        throw createNotImplementedError('Performance.timerify')
      }
      get nodeTiming() {
        return nodeTiming
      }
      eventLoopUtilization() {
        return {}
      }
      markResourceTiming() {
        return new PerformanceResourceTiming('')
      }
      onresourcetimingbufferfull = null
      now() {
        if (this.timeOrigin === _timeOrigin) {
          return _performanceNow()
        }
        return Date.now() - this.timeOrigin
      }
      clearMarks(markName) {
        this._entries = markName
          ? this._entries.filter((e) => e.name !== markName)
          : this._entries.filter((e) => e.entryType !== 'mark')
      }
      clearMeasures(measureName) {
        this._entries = measureName
          ? this._entries.filter((e) => e.name !== measureName)
          : this._entries.filter((e) => e.entryType !== 'measure')
      }
      clearResourceTimings() {
        this._entries = this._entries.filter(
          (e) => e.entryType !== 'resource' || e.entryType !== 'navigation'
        )
      }
      getEntries() {
        return this._entries
      }
      getEntriesByName(name, type) {
        return this._entries.filter(
          (e) => e.name === name && (!type || e.entryType === type)
        )
      }
      getEntriesByType(type) {
        return this._entries.filter((e) => e.entryType === type)
      }
      mark(name, options) {
        const entry = new PerformanceMark(name, options)
        this._entries.push(entry)
        return entry
      }
      measure(measureName, startOrMeasureOptions, endMark) {
        let start
        let end
        if (typeof startOrMeasureOptions === 'string') {
          start = this.getEntriesByName(startOrMeasureOptions, 'mark')[0]
            ?.startTime
          end = this.getEntriesByName(endMark, 'mark')[0]?.startTime
        } else {
          start = Number.parseFloat(startOrMeasureOptions?.start) || this.now()
          end = Number.parseFloat(startOrMeasureOptions?.end) || this.now()
        }
        const entry = new PerformanceMeasure(measureName, {
          startTime: start,
          detail: {
            start,
            end
          }
        })
        this._entries.push(entry)
        return entry
      }
      setResourceTimingBufferSize(maxSize) {
        this._resourceTimingBufferSize = maxSize
      }
      addEventListener(type, listener, options) {
        throw createNotImplementedError('Performance.addEventListener')
      }
      removeEventListener(type, listener, options) {
        throw createNotImplementedError('Performance.removeEventListener')
      }
      dispatchEvent(event) {
        throw createNotImplementedError('Performance.dispatchEvent')
      }
      toJSON() {
        return this
      }
    }
    PerformanceObserver = class {
      static {
        __name(this, 'PerformanceObserver')
      }
      __unenv__ = true
      static supportedEntryTypes = []
      _callback = null
      constructor(callback) {
        this._callback = callback
      }
      takeRecords() {
        return []
      }
      disconnect() {
        throw createNotImplementedError('PerformanceObserver.disconnect')
      }
      observe(options) {
        throw createNotImplementedError('PerformanceObserver.observe')
      }
      bind(fn) {
        return fn
      }
      runInAsyncScope(fn, thisArg, ...args) {
        return fn.call(thisArg, ...args)
      }
      asyncId() {
        return 0
      }
      triggerAsyncId() {
        return 0
      }
      emitDestroy() {
        return this
      }
    }
    performance =
      globalThis.performance && 'addEventListener' in globalThis.performance
        ? globalThis.performance
        : new Performance()
  }
})

// ../../../../.bun/install/cache/.bunx-1001/wrangler@latest/node_modules/unenv/dist/runtime/node/perf_hooks.mjs
var init_perf_hooks = __esm({
  '../../../../.bun/install/cache/.bunx-1001/wrangler@latest/node_modules/unenv/dist/runtime/node/perf_hooks.mjs'() {
    init_virtual_unenv_global_polyfill_cloudflare_unenv_preset_node_process()
    init_performance2()
    init_performance()
  }
})

// ../../../../.bun/install/cache/.bunx-1001/wrangler@latest/node_modules/@cloudflare/unenv-preset/dist/runtime/polyfill/performance.mjs
var init_performance2 = __esm({
  '../../../../.bun/install/cache/.bunx-1001/wrangler@latest/node_modules/@cloudflare/unenv-preset/dist/runtime/polyfill/performance.mjs'() {
    init_perf_hooks()
    if (!('__unenv__' in performance)) {
      const proto = Performance.prototype
      for (const key of Object.getOwnPropertyNames(proto)) {
        if (key !== 'constructor' && !(key in performance)) {
          const desc = Object.getOwnPropertyDescriptor(proto, key)
          if (desc) {
            Object.defineProperty(performance, key, desc)
          }
        }
      }
    }
    globalThis.performance = performance
    globalThis.Performance = Performance
    globalThis.PerformanceEntry = PerformanceEntry
    globalThis.PerformanceMark = PerformanceMark
    globalThis.PerformanceMeasure = PerformanceMeasure
    globalThis.PerformanceObserver = PerformanceObserver
    globalThis.PerformanceObserverEntryList = PerformanceObserverEntryList
    globalThis.PerformanceResourceTiming = PerformanceResourceTiming
  }
})

// ../../../../.bun/install/cache/.bunx-1001/wrangler@latest/node_modules/unenv/dist/runtime/node/internal/process/hrtime.mjs
var hrtime
var init_hrtime = __esm({
  '../../../../.bun/install/cache/.bunx-1001/wrangler@latest/node_modules/unenv/dist/runtime/node/internal/process/hrtime.mjs'() {
    init_virtual_unenv_global_polyfill_cloudflare_unenv_preset_node_process()
    init_performance2()
    hrtime = /* @__PURE__ */ Object.assign(
      /* @__PURE__ */ __name(function hrtime2(startTime) {
        const now = Date.now()
        const seconds = Math.trunc(now / 1e3)
        const nanos = (now % 1e3) * 1e6
        if (startTime) {
          let diffSeconds = seconds - startTime[0]
          let diffNanos = nanos - startTime[0]
          if (diffNanos < 0) {
            diffSeconds = diffSeconds - 1
            diffNanos = 1e9 + diffNanos
          }
          return [diffSeconds, diffNanos]
        }
        return [seconds, nanos]
      }, 'hrtime'),
      {
        bigint: /* @__PURE__ */ __name(function bigint() {
          return BigInt(Date.now() * 1e6)
        }, 'bigint')
      }
    )
  }
})

// ../../../../.bun/install/cache/.bunx-1001/wrangler@latest/node_modules/unenv/dist/runtime/node/internal/tty/read-stream.mjs
var ReadStream
var init_read_stream = __esm({
  '../../../../.bun/install/cache/.bunx-1001/wrangler@latest/node_modules/unenv/dist/runtime/node/internal/tty/read-stream.mjs'() {
    init_virtual_unenv_global_polyfill_cloudflare_unenv_preset_node_process()
    init_performance2()
    ReadStream = class {
      static {
        __name(this, 'ReadStream')
      }
      fd
      isRaw = false
      isTTY = false
      constructor(fd) {
        this.fd = fd
      }
      setRawMode(mode) {
        this.isRaw = mode
        return this
      }
    }
  }
})

// ../../../../.bun/install/cache/.bunx-1001/wrangler@latest/node_modules/unenv/dist/runtime/node/internal/tty/write-stream.mjs
var WriteStream
var init_write_stream = __esm({
  '../../../../.bun/install/cache/.bunx-1001/wrangler@latest/node_modules/unenv/dist/runtime/node/internal/tty/write-stream.mjs'() {
    init_virtual_unenv_global_polyfill_cloudflare_unenv_preset_node_process()
    init_performance2()
    WriteStream = class {
      static {
        __name(this, 'WriteStream')
      }
      fd
      columns = 80
      rows = 24
      isTTY = false
      constructor(fd) {
        this.fd = fd
      }
      clearLine(dir, callback) {
        callback && callback()
        return false
      }
      clearScreenDown(callback) {
        callback && callback()
        return false
      }
      cursorTo(x, y, callback) {
        callback && typeof callback === 'function' && callback()
        return false
      }
      moveCursor(dx, dy, callback) {
        callback && callback()
        return false
      }
      getColorDepth(env2) {
        return 1
      }
      hasColors(count, env2) {
        return false
      }
      getWindowSize() {
        return [this.columns, this.rows]
      }
      write(str, encoding, cb) {
        if (str instanceof Uint8Array) {
          str = new TextDecoder().decode(str)
        }
        try {
          console.log(str)
        } catch {}
        cb && typeof cb === 'function' && cb()
        return false
      }
    }
  }
})

// ../../../../.bun/install/cache/.bunx-1001/wrangler@latest/node_modules/unenv/dist/runtime/node/tty.mjs
var init_tty = __esm({
  '../../../../.bun/install/cache/.bunx-1001/wrangler@latest/node_modules/unenv/dist/runtime/node/tty.mjs'() {
    init_virtual_unenv_global_polyfill_cloudflare_unenv_preset_node_process()
    init_performance2()
    init_read_stream()
    init_write_stream()
  }
})

// ../../../../.bun/install/cache/.bunx-1001/wrangler@latest/node_modules/unenv/dist/runtime/node/internal/process/node-version.mjs
var NODE_VERSION
var init_node_version = __esm({
  '../../../../.bun/install/cache/.bunx-1001/wrangler@latest/node_modules/unenv/dist/runtime/node/internal/process/node-version.mjs'() {
    init_virtual_unenv_global_polyfill_cloudflare_unenv_preset_node_process()
    init_performance2()
    NODE_VERSION = '22.14.0'
  }
})

// ../../../../.bun/install/cache/.bunx-1001/wrangler@latest/node_modules/unenv/dist/runtime/node/internal/process/process.mjs
import { EventEmitter } from 'node:events'
var Process
var init_process = __esm({
  '../../../../.bun/install/cache/.bunx-1001/wrangler@latest/node_modules/unenv/dist/runtime/node/internal/process/process.mjs'() {
    init_virtual_unenv_global_polyfill_cloudflare_unenv_preset_node_process()
    init_performance2()
    init_tty()
    init_utils()
    init_node_version()
    Process = class _Process extends EventEmitter {
      static {
        __name(this, 'Process')
      }
      env
      hrtime
      nextTick
      constructor(impl) {
        super()
        this.env = impl.env
        this.hrtime = impl.hrtime
        this.nextTick = impl.nextTick
        for (const prop of [
          ...Object.getOwnPropertyNames(_Process.prototype),
          ...Object.getOwnPropertyNames(EventEmitter.prototype)
        ]) {
          const value = this[prop]
          if (typeof value === 'function') {
            this[prop] = value.bind(this)
          }
        }
      }
      // --- event emitter ---
      emitWarning(warning, type, code) {
        console.warn(
          `${code ? `[${code}] ` : ''}${type ? `${type}: ` : ''}${warning}`
        )
      }
      emit(...args) {
        return super.emit(...args)
      }
      listeners(eventName) {
        return super.listeners(eventName)
      }
      // --- stdio (lazy initializers) ---
      #stdin
      #stdout
      #stderr
      get stdin() {
        return (this.#stdin ??= new ReadStream(0))
      }
      get stdout() {
        return (this.#stdout ??= new WriteStream(1))
      }
      get stderr() {
        return (this.#stderr ??= new WriteStream(2))
      }
      // --- cwd ---
      #cwd = '/'
      chdir(cwd2) {
        this.#cwd = cwd2
      }
      cwd() {
        return this.#cwd
      }
      // --- dummy props and getters ---
      arch = ''
      platform = ''
      argv = []
      argv0 = ''
      execArgv = []
      execPath = ''
      title = ''
      pid = 200
      ppid = 100
      get version() {
        return `v${NODE_VERSION}`
      }
      get versions() {
        return { node: NODE_VERSION }
      }
      get allowedNodeEnvironmentFlags() {
        return /* @__PURE__ */ new Set()
      }
      get sourceMapsEnabled() {
        return false
      }
      get debugPort() {
        return 0
      }
      get throwDeprecation() {
        return false
      }
      get traceDeprecation() {
        return false
      }
      get features() {
        return {}
      }
      get release() {
        return {}
      }
      get connected() {
        return false
      }
      get config() {
        return {}
      }
      get moduleLoadList() {
        return []
      }
      constrainedMemory() {
        return 0
      }
      availableMemory() {
        return 0
      }
      uptime() {
        return 0
      }
      resourceUsage() {
        return {}
      }
      // --- noop methods ---
      ref() {}
      unref() {}
      // --- unimplemented methods ---
      umask() {
        throw createNotImplementedError('process.umask')
      }
      getBuiltinModule() {
        return void 0
      }
      getActiveResourcesInfo() {
        throw createNotImplementedError('process.getActiveResourcesInfo')
      }
      exit() {
        throw createNotImplementedError('process.exit')
      }
      reallyExit() {
        throw createNotImplementedError('process.reallyExit')
      }
      kill() {
        throw createNotImplementedError('process.kill')
      }
      abort() {
        throw createNotImplementedError('process.abort')
      }
      dlopen() {
        throw createNotImplementedError('process.dlopen')
      }
      setSourceMapsEnabled() {
        throw createNotImplementedError('process.setSourceMapsEnabled')
      }
      loadEnvFile() {
        throw createNotImplementedError('process.loadEnvFile')
      }
      disconnect() {
        throw createNotImplementedError('process.disconnect')
      }
      cpuUsage() {
        throw createNotImplementedError('process.cpuUsage')
      }
      setUncaughtExceptionCaptureCallback() {
        throw createNotImplementedError(
          'process.setUncaughtExceptionCaptureCallback'
        )
      }
      hasUncaughtExceptionCaptureCallback() {
        throw createNotImplementedError(
          'process.hasUncaughtExceptionCaptureCallback'
        )
      }
      initgroups() {
        throw createNotImplementedError('process.initgroups')
      }
      openStdin() {
        throw createNotImplementedError('process.openStdin')
      }
      assert() {
        throw createNotImplementedError('process.assert')
      }
      binding() {
        throw createNotImplementedError('process.binding')
      }
      // --- attached interfaces ---
      permission = {
        has: /* @__PURE__ */ notImplemented('process.permission.has')
      }
      report = {
        directory: '',
        filename: '',
        signal: 'SIGUSR2',
        compact: false,
        reportOnFatalError: false,
        reportOnSignal: false,
        reportOnUncaughtException: false,
        getReport: /* @__PURE__ */ notImplemented('process.report.getReport'),
        writeReport: /* @__PURE__ */ notImplemented(
          'process.report.writeReport'
        )
      }
      finalization = {
        register: /* @__PURE__ */ notImplemented(
          'process.finalization.register'
        ),
        unregister: /* @__PURE__ */ notImplemented(
          'process.finalization.unregister'
        ),
        registerBeforeExit: /* @__PURE__ */ notImplemented(
          'process.finalization.registerBeforeExit'
        )
      }
      memoryUsage = Object.assign(
        () => ({
          arrayBuffers: 0,
          rss: 0,
          external: 0,
          heapTotal: 0,
          heapUsed: 0
        }),
        { rss: /* @__PURE__ */ __name(() => 0, 'rss') }
      )
      // --- undefined props ---
      mainModule = void 0
      domain = void 0
      // optional
      send = void 0
      exitCode = void 0
      channel = void 0
      getegid = void 0
      geteuid = void 0
      getgid = void 0
      getgroups = void 0
      getuid = void 0
      setegid = void 0
      seteuid = void 0
      setgid = void 0
      setgroups = void 0
      setuid = void 0
      // internals
      _events = void 0
      _eventsCount = void 0
      _exiting = void 0
      _maxListeners = void 0
      _debugEnd = void 0
      _debugProcess = void 0
      _fatalException = void 0
      _getActiveHandles = void 0
      _getActiveRequests = void 0
      _kill = void 0
      _preload_modules = void 0
      _rawDebug = void 0
      _startProfilerIdleNotifier = void 0
      _stopProfilerIdleNotifier = void 0
      _tickCallback = void 0
      _disconnect = void 0
      _handleQueue = void 0
      _pendingMessage = void 0
      _channel = void 0
      _send = void 0
      _linkedBinding = void 0
    }
  }
})

// ../../../../.bun/install/cache/.bunx-1001/wrangler@latest/node_modules/@cloudflare/unenv-preset/dist/runtime/node/process.mjs
var globalProcess,
  getBuiltinModule,
  workerdProcess,
  unenvProcess,
  exit,
  features,
  platform,
  _channel,
  _debugEnd,
  _debugProcess,
  _disconnect,
  _events,
  _eventsCount,
  _exiting,
  _fatalException,
  _getActiveHandles,
  _getActiveRequests,
  _handleQueue,
  _kill,
  _linkedBinding,
  _maxListeners,
  _pendingMessage,
  _preload_modules,
  _rawDebug,
  _send,
  _startProfilerIdleNotifier,
  _stopProfilerIdleNotifier,
  _tickCallback,
  abort,
  addListener,
  allowedNodeEnvironmentFlags,
  arch,
  argv,
  argv0,
  assert,
  availableMemory,
  binding,
  channel,
  chdir,
  config,
  connected,
  constrainedMemory,
  cpuUsage,
  cwd,
  debugPort,
  disconnect,
  dlopen,
  domain,
  emit,
  emitWarning,
  env,
  eventNames,
  execArgv,
  execPath,
  exitCode,
  finalization,
  getActiveResourcesInfo,
  getegid,
  geteuid,
  getgid,
  getgroups,
  getMaxListeners,
  getuid,
  hasUncaughtExceptionCaptureCallback,
  hrtime3,
  initgroups,
  kill,
  listenerCount,
  listeners,
  loadEnvFile,
  mainModule,
  memoryUsage,
  moduleLoadList,
  nextTick,
  off,
  on,
  once,
  openStdin,
  permission,
  pid,
  ppid,
  prependListener,
  prependOnceListener,
  rawListeners,
  reallyExit,
  ref,
  release,
  removeAllListeners,
  removeListener,
  report,
  resourceUsage,
  send,
  setegid,
  seteuid,
  setgid,
  setgroups,
  setMaxListeners,
  setSourceMapsEnabled,
  setuid,
  setUncaughtExceptionCaptureCallback,
  sourceMapsEnabled,
  stderr,
  stdin,
  stdout,
  throwDeprecation,
  title,
  traceDeprecation,
  umask,
  unref,
  uptime,
  version,
  versions,
  _process,
  process_default
var init_process2 = __esm({
  '../../../../.bun/install/cache/.bunx-1001/wrangler@latest/node_modules/@cloudflare/unenv-preset/dist/runtime/node/process.mjs'() {
    init_virtual_unenv_global_polyfill_cloudflare_unenv_preset_node_process()
    init_performance2()
    init_hrtime()
    init_process()
    globalProcess = globalThis['process']
    getBuiltinModule = globalProcess.getBuiltinModule
    workerdProcess = getBuiltinModule('node:process')
    unenvProcess = new Process({
      env: globalProcess.env,
      hrtime,
      // `nextTick` is available from workerd process v1
      nextTick: workerdProcess.nextTick
    })
    ;({ exit, features, platform } = workerdProcess)
    ;({
      _channel,
      _debugEnd,
      _debugProcess,
      _disconnect,
      _events,
      _eventsCount,
      _exiting,
      _fatalException,
      _getActiveHandles,
      _getActiveRequests,
      _handleQueue,
      _kill,
      _linkedBinding,
      _maxListeners,
      _pendingMessage,
      _preload_modules,
      _rawDebug,
      _send,
      _startProfilerIdleNotifier,
      _stopProfilerIdleNotifier,
      _tickCallback,
      abort,
      addListener,
      allowedNodeEnvironmentFlags,
      arch,
      argv,
      argv0,
      assert,
      availableMemory,
      binding,
      channel,
      chdir,
      config,
      connected,
      constrainedMemory,
      cpuUsage,
      cwd,
      debugPort,
      disconnect,
      dlopen,
      domain,
      emit,
      emitWarning,
      env,
      eventNames,
      execArgv,
      execPath,
      exitCode,
      finalization,
      getActiveResourcesInfo,
      getegid,
      geteuid,
      getgid,
      getgroups,
      getMaxListeners,
      getuid,
      hasUncaughtExceptionCaptureCallback,
      hrtime: hrtime3,
      initgroups,
      kill,
      listenerCount,
      listeners,
      loadEnvFile,
      mainModule,
      memoryUsage,
      moduleLoadList,
      nextTick,
      off,
      on,
      once,
      openStdin,
      permission,
      pid,
      ppid,
      prependListener,
      prependOnceListener,
      rawListeners,
      reallyExit,
      ref,
      release,
      removeAllListeners,
      removeListener,
      report,
      resourceUsage,
      send,
      setegid,
      seteuid,
      setgid,
      setgroups,
      setMaxListeners,
      setSourceMapsEnabled,
      setuid,
      setUncaughtExceptionCaptureCallback,
      sourceMapsEnabled,
      stderr,
      stdin,
      stdout,
      throwDeprecation,
      title,
      traceDeprecation,
      umask,
      unref,
      uptime,
      version,
      versions
    } = unenvProcess)
    _process = {
      abort,
      addListener,
      allowedNodeEnvironmentFlags,
      hasUncaughtExceptionCaptureCallback,
      setUncaughtExceptionCaptureCallback,
      loadEnvFile,
      sourceMapsEnabled,
      arch,
      argv,
      argv0,
      chdir,
      config,
      connected,
      constrainedMemory,
      availableMemory,
      cpuUsage,
      cwd,
      debugPort,
      dlopen,
      disconnect,
      emit,
      emitWarning,
      env,
      eventNames,
      execArgv,
      execPath,
      exit,
      finalization,
      features,
      getBuiltinModule,
      getActiveResourcesInfo,
      getMaxListeners,
      hrtime: hrtime3,
      kill,
      listeners,
      listenerCount,
      memoryUsage,
      nextTick,
      on,
      off,
      once,
      pid,
      platform,
      ppid,
      prependListener,
      prependOnceListener,
      rawListeners,
      release,
      removeAllListeners,
      removeListener,
      report,
      resourceUsage,
      setMaxListeners,
      setSourceMapsEnabled,
      stderr,
      stdin,
      stdout,
      title,
      throwDeprecation,
      traceDeprecation,
      umask,
      uptime,
      version,
      versions,
      // @ts-expect-error old API
      domain,
      initgroups,
      moduleLoadList,
      reallyExit,
      openStdin,
      assert,
      binding,
      send,
      exitCode,
      channel,
      getegid,
      geteuid,
      getgid,
      getgroups,
      getuid,
      setegid,
      seteuid,
      setgid,
      setgroups,
      setuid,
      permission,
      mainModule,
      _events,
      _eventsCount,
      _exiting,
      _maxListeners,
      _debugEnd,
      _debugProcess,
      _fatalException,
      _getActiveHandles,
      _getActiveRequests,
      _kill,
      _preload_modules,
      _rawDebug,
      _startProfilerIdleNotifier,
      _stopProfilerIdleNotifier,
      _tickCallback,
      _disconnect,
      _handleQueue,
      _pendingMessage,
      _channel,
      _send,
      _linkedBinding
    }
    process_default = _process
  }
})

// ../../../../.bun/install/cache/.bunx-1001/wrangler@latest/node_modules/wrangler/_virtual_unenv_global_polyfill-@cloudflare-unenv-preset-node-process
var init_virtual_unenv_global_polyfill_cloudflare_unenv_preset_node_process =
  __esm({
    '../../../../.bun/install/cache/.bunx-1001/wrangler@latest/node_modules/wrangler/_virtual_unenv_global_polyfill-@cloudflare-unenv-preset-node-process'() {
      init_process2()
      globalThis.process = process_default
    }
  })

// ../../../../rs/any/anydb/npm/pg/pgErr.js
var ERR_PROTOCOL,
  ERR_AUTH,
  ERR_SOCKET,
  ERR_CLOSED,
  ERR_TYPE,
  ERR_PG,
  ERR_CONFIG,
  ERR_LIMIT,
  ERR_TLS,
  pgErr
var init_pgErr = __esm({
  '../../../../rs/any/anydb/npm/pg/pgErr.js'() {
    init_virtual_unenv_global_polyfill_cloudflare_unenv_preset_node_process()
    init_performance2()
    ERR_PROTOCOL = 1
    ERR_AUTH = 2
    ERR_SOCKET = 3
    ERR_CLOSED = 4
    ERR_TYPE = 5
    ERR_PG = 6
    ERR_CONFIG = 7
    ERR_LIMIT = 8
    ERR_TLS = 9
    pgErr = /* @__PURE__ */ __name((code, message, field_li = []) => {
      const err = new Error(message)
      err.code = code
      for (let i = 0; i < field_li.length; ++i) {
        const [key, val] = field_li[i]
        if (val !== void 0 && val !== null) err[key] = val
      }
      return err
    }, 'pgErr')
  }
})

// ../../../../rs/any/anydb/npm/pg/pgUtil.js
var utf8Enc,
  utf8Dec,
  optGet,
  byteConcat,
  int16Enc,
  int32Enc,
  int32Dec,
  cstringEnc,
  cstringDec,
  base64Enc,
  base64Dec,
  hex_digit,
  hexEnc,
  hexDec,
  md5_shift,
  md5_k,
  md5Byte,
  md5Hex,
  xorByte
var init_pgUtil = __esm({
  '../../../../rs/any/anydb/npm/pg/pgUtil.js'() {
    init_virtual_unenv_global_polyfill_cloudflare_unenv_preset_node_process()
    init_performance2()
    init_pgErr()
    utf8Enc = new TextEncoder()
    utf8Dec = new TextDecoder()
    optGet = /* @__PURE__ */ __name((opt_li, key, fallback) => {
      if (!opt_li) return fallback
      for (let i = 0; i < opt_li.length; ++i) {
        if (opt_li[i][0] === key) return opt_li[i][1]
      }
      return fallback
    }, 'optGet')
    byteConcat = /* @__PURE__ */ __name((part_li) => {
      let total = 0
      for (let i = 0; i < part_li.length; ++i) total += part_li[i].length
      const out = new Uint8Array(total)
      let off2 = 0
      for (let i = 0; i < part_li.length; ++i) {
        const part = part_li[i]
        out.set(part, off2)
        off2 += part.length
      }
      return out
    }, 'byteConcat')
    int16Enc = /* @__PURE__ */ __name((val) => {
      const out = new Uint8Array(2)
      new DataView(out.buffer).setInt16(0, val)
      return out
    }, 'int16Enc')
    int32Enc = /* @__PURE__ */ __name((val) => {
      const out = new Uint8Array(4)
      new DataView(out.buffer).setInt32(0, val)
      return out
    }, 'int32Enc')
    int32Dec = /* @__PURE__ */ __name(
      (bytes, off2) =>
        new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getInt32(
          off2
        ),
      'int32Dec'
    )
    cstringEnc = /* @__PURE__ */ __name((text) => {
      if (text.includes('\0'))
        throw pgErr(ERR_PROTOCOL, 'string contains NUL byte')
      const body = utf8Enc.encode(text),
        out = new Uint8Array(body.length + 1)
      out.set(body)
      return out
    }, 'cstringEnc')
    cstringDec = /* @__PURE__ */ __name((bytes, off2 = 0) => {
      let end = off2
      while (end < bytes.length && bytes[end] !== 0) ++end
      if (end >= bytes.length) throw pgErr(ERR_PROTOCOL, 'unterminated cstring')
      return [utf8Dec.decode(bytes.subarray(off2, end)), end + 1]
    }, 'cstringDec')
    base64Enc = /* @__PURE__ */ __name((bytes) => {
      let bin = ''
      for (let i = 0; i < bytes.length; ++i)
        bin += String.fromCharCode(bytes[i])
      return btoa(bin)
    }, 'base64Enc')
    base64Dec = /* @__PURE__ */ __name((text) => {
      const bin = atob(text),
        out = new Uint8Array(bin.length)
      for (let i = 0; i < bin.length; ++i) out[i] = bin.charCodeAt(i)
      return out
    }, 'base64Dec')
    hex_digit = '0123456789abcdef'
    hexEnc = /* @__PURE__ */ __name((bytes) => {
      let out = ''
      for (let i = 0; i < bytes.length; ++i) {
        const val = bytes[i]
        out += hex_digit[val >> 4] + hex_digit[val & 15]
      }
      return out
    }, 'hexEnc')
    hexDec = /* @__PURE__ */ __name((text) => {
      if (text.length % 2 !== 0) throw pgErr(ERR_PROTOCOL, 'odd hex length')
      const out = new Uint8Array(text.length / 2)
      for (let i = 0; i < out.length; ++i) {
        const val = Number.parseInt(text.slice(i * 2, i * 2 + 2), 16)
        if (Number.isNaN(val)) throw pgErr(ERR_PROTOCOL, 'invalid hex digit')
        out[i] = val
      }
      return out
    }, 'hexDec')
    md5_shift = [
      7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20,
      5, 9, 14, 20, 5, 9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4,
      11, 16, 23, 4, 11, 16, 23, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6,
      10, 15, 21
    ]
    md5_k = new Uint32Array(64)
    for (let i = 0; i < 64; ++i) {
      md5_k[i] = Math.floor(Math.abs(Math.sin(i + 1)) * 4294967296) >>> 0
    }
    md5Byte = /* @__PURE__ */ __name((input) => {
      const bytes =
          input instanceof Uint8Array ? input : utf8Enc.encode(String(input)),
        pad_len = Math.ceil((bytes.length + 9) / 64) * 64,
        buf = new Uint8Array(pad_len),
        view = new DataView(buf.buffer)
      buf.set(bytes)
      buf[bytes.length] = 128
      const bit_lo = (bytes.length * 8) >>> 0,
        bit_hi = Math.floor((bytes.length * 8) / 4294967296) >>> 0
      view.setUint32(pad_len - 8, bit_lo, true)
      view.setUint32(pad_len - 4, bit_hi, true)
      let a0 = 1732584193,
        b0 = 4023233417,
        c0 = 2562383102,
        d0 = 271733878
      for (let off2 = 0; off2 < pad_len; off2 += 64) {
        const word_li = new Uint32Array(16)
        for (let i = 0; i < 16; ++i)
          word_li[i] = view.getUint32(off2 + i * 4, true)
        let a = a0,
          b = b0,
          c = c0,
          d = d0
        for (let i = 0; i < 64; ++i) {
          let func, idx
          if (i < 16) {
            func = (b & c) | (~b & d)
            idx = i
          } else if (i < 32) {
            func = (d & b) | (~d & c)
            idx = (5 * i + 1) % 16
          } else if (i < 48) {
            func = b ^ c ^ d
            idx = (3 * i + 5) % 16
          } else {
            func = c ^ (b | ~d)
            idx = (7 * i) % 16
          }
          const tmp = d
          d = c
          c = b
          const sum = (a + func + md5_k[i] + word_li[idx]) >>> 0,
            rot = md5_shift[i]
          b = (b + (((sum << rot) | (sum >>> (32 - rot))) >>> 0)) >>> 0
          a = tmp
        }
        a0 = (a0 + a) >>> 0
        b0 = (b0 + b) >>> 0
        c0 = (c0 + c) >>> 0
        d0 = (d0 + d) >>> 0
      }
      const out = new Uint8Array(16),
        out_view = new DataView(out.buffer)
      out_view.setUint32(0, a0, true)
      out_view.setUint32(4, b0, true)
      out_view.setUint32(8, c0, true)
      out_view.setUint32(12, d0, true)
      return out
    }, 'md5Byte')
    md5Hex = /* @__PURE__ */ __name((input) => hexEnc(md5Byte(input)), 'md5Hex')
    xorByte = /* @__PURE__ */ __name((left, right) => {
      if (left.length !== right.length)
        throw pgErr(ERR_PROTOCOL, 'xor length mismatch')
      const out = new Uint8Array(left.length)
      for (let i = 0; i < left.length; ++i) out[i] = left[i] ^ right[i]
      return out
    }, 'xorByte')
  }
})

// ../../../../rs/any/anydb/npm/pg/sockIo.js
var SOCK_READ,
  SOCK_WRITE,
  SOCK_END,
  SOCK_CLOSE,
  SOCK_START_TLS,
  SOCK_OPT_HOST,
  SOCK_OPT_PORT,
  SOCK_OPT_TLS,
  SOCK_OPT_SERVER_NAME,
  SOCK_OPT_CA,
  SOCK_OPT_INSECURE
var init_sockIo = __esm({
  '../../../../rs/any/anydb/npm/pg/sockIo.js'() {
    init_virtual_unenv_global_polyfill_cloudflare_unenv_preset_node_process()
    init_performance2()
    SOCK_READ = 0
    SOCK_WRITE = 1
    SOCK_END = 2
    SOCK_CLOSE = 3
    SOCK_START_TLS = 4
    SOCK_OPT_HOST = 1
    SOCK_OPT_PORT = 2
    SOCK_OPT_TLS = 3
    SOCK_OPT_SERVER_NAME = 4
    SOCK_OPT_CA = 5
    SOCK_OPT_INSECURE = 6
  }
})

// ../../../../rs/any/anydb/npm/pg/sockCf.js
var sockCf_exports = {}
__export(sockCf_exports, {
  sockCfConnect: () => sockCfConnect
})
import { connect as cfConnect } from 'cloudflare:sockets'
var socketBind, sockCfConnect
var init_sockCf = __esm({
  '../../../../rs/any/anydb/npm/pg/sockCf.js'() {
    init_virtual_unenv_global_polyfill_cloudflare_unenv_preset_node_process()
    init_performance2()
    init_pgErr()
    init_pgUtil()
    init_sockIo()
    socketBind = /* @__PURE__ */ __name((socket) => {
      let reader = socket.readable.getReader(),
        writer = socket.writable.getWriter(),
        last = socket
      const read = /* @__PURE__ */ __name(async () => {
        const { value, done } = await reader.read()
        return done ? new Uint8Array(0) : value
      }, 'read')
      const write = /* @__PURE__ */ __name(async (bytes) => {
        try {
          await writer.write(bytes)
        } catch (err) {
          throw pgErr(ERR_SOCKET, 'socket write failed: ' + String(err))
        }
      }, 'write')
      const end = /* @__PURE__ */ __name(async () => {
        await writer.close()
      }, 'end')
      const close = /* @__PURE__ */ __name(async () => {
        try {
          await reader.cancel()
        } catch {}
        try {
          await writer.abort()
        } catch {}
      }, 'close')
      const startTls = /* @__PURE__ */ __name(async () => {
        if (typeof last.startTls !== 'function')
          throw pgErr(ERR_TLS, 'STARTTLS is not supported by this socket')
        last = await last.startTls()
        reader = last.readable.getReader()
        writer = last.writable.getWriter()
      }, 'startTls')
      return [read, write, end, close, startTls]
    }, 'socketBind')
    sockCfConnect = /* @__PURE__ */ __name(async (opt_li) => {
      const host = optGet(opt_li, SOCK_OPT_HOST, '127.0.0.1'),
        port = optGet(opt_li, SOCK_OPT_PORT, 5432),
        use_tls = Boolean(optGet(opt_li, SOCK_OPT_TLS, false)),
        socket = cfConnect(
          { hostname: host, port },
          { secureTransport: use_tls ? 'on' : 'starttls' }
        )
      try {
        await socket.opened
      } catch (err) {
        throw pgErr(ERR_SOCKET, 'socket connect failed: ' + String(err))
      }
      return socketBind(socket)
    }, 'sockCfConnect')
  }
})

// src/index.js
init_virtual_unenv_global_polyfill_cloudflare_unenv_preset_node_process()
init_performance2()

// ../../../../rs/any/anydb/npm/pg/envWorkerd.js
init_virtual_unenv_global_polyfill_cloudflare_unenv_preset_node_process()
init_performance2()

// ../../../../rs/any/anydb/npm/pg/pgConn.js
init_virtual_unenv_global_polyfill_cloudflare_unenv_preset_node_process()
init_performance2()

// ../../../../rs/any/anydb/npm/pg/pgWire.js
init_virtual_unenv_global_polyfill_cloudflare_unenv_preset_node_process()
init_performance2()
init_pgErr()
init_pgUtil()
var PROTOCOL_V3 = 196608
var SSL_REQUEST_CODE = 80877103
var MAX_FRAME_BYTE = 64 * 1024 * 1024
var MSG_AUTHENTICATION = 82
var MSG_PARAMETER_STATUS = 83
var MSG_BACKEND_KEY_DATA = 75
var MSG_READY_FOR_QUERY = 90
var MSG_ROW_DESCRIPTION = 84
var MSG_DATA_ROW = 68
var MSG_COMMAND_COMPLETE = 67
var MSG_ERROR_RESPONSE = 69
var MSG_NOTICE_RESPONSE = 78
var MSG_PARSE_COMPLETE = 49
var MSG_BIND_COMPLETE = 50
var MSG_CLOSE_COMPLETE = 51
var MSG_NO_DATA = 110
var MSG_EMPTY_QUERY_RESPONSE = 73
var MSG_QUERY = 81
var MSG_PARSE = 80
var MSG_BIND = 66
var MSG_DESCRIBE = 68
var MSG_EXECUTE = 69
var MSG_SYNC = 83
var MSG_TERMINATE = 88
var MSG_PASSWORD = 112
var AUTH_OK = 0
var AUTH_CLEARTEXT = 3
var AUTH_MD5 = 5
var AUTH_SASL = 10
var AUTH_SASL_CONTINUE = 11
var AUTH_SASL_FINAL = 12
var DESCRIBE_PORTAL = 80
var frameBuild = /* @__PURE__ */ __name((type_byte, payload) => {
  const len = payload.length + 4
  if (len > MAX_FRAME_BYTE) throw pgErr(ERR_LIMIT, 'frame exceeds maximum size')
  const out = new Uint8Array(1 + len)
  out[0] = type_byte
  new DataView(out.buffer).setInt32(1, len)
  out.set(payload, 5)
  return out
}, 'frameBuild')
var startupEncode = /* @__PURE__ */ __name((param_li) => {
  const part_li = []
  for (let i = 0; i < param_li.length; ++i) {
    const [key, val] = param_li[i]
    if (val === void 0 || val === null || val === '') continue
    part_li.push(cstringEnc(String(key)), cstringEnc(String(val)))
  }
  const body = byteConcat([
    int32Enc(PROTOCOL_V3),
    ...part_li,
    new Uint8Array(1)
  ])
  return byteConcat([int32Enc(body.length + 4), body])
}, 'startupEncode')
var sslRequestEncode = /* @__PURE__ */ __name(
  () => byteConcat([int32Enc(8), int32Enc(SSL_REQUEST_CODE)]),
  'sslRequestEncode'
)
var queryEncode = /* @__PURE__ */ __name(
  (sql) => frameBuild(MSG_QUERY, byteConcat([cstringEnc(sql)])),
  'queryEncode'
)
var parseEncode = /* @__PURE__ */ __name((name, sql, oid_li = []) => {
  const part_li = [cstringEnc(name), cstringEnc(sql), int16Enc(oid_li.length)]
  for (let i = 0; i < oid_li.length; ++i) part_li.push(int32Enc(oid_li[i] | 0))
  return frameBuild(MSG_PARSE, byteConcat(part_li))
}, 'parseEncode')
var bindEncode = /* @__PURE__ */ __name(
  (portal, stmt, fmt_li, val_li, result_fmt_li = []) => {
    const part_li = [
      cstringEnc(portal),
      cstringEnc(stmt),
      int16Enc(fmt_li.length)
    ]
    for (let i = 0; i < fmt_li.length; ++i) part_li.push(int16Enc(fmt_li[i]))
    part_li.push(int16Enc(val_li.length))
    for (let i = 0; i < val_li.length; ++i) {
      const val = val_li[i]
      if (val === null || val === void 0) {
        part_li.push(int32Enc(-1))
      } else {
        part_li.push(int32Enc(val.length), val)
      }
    }
    part_li.push(int16Enc(result_fmt_li.length))
    for (let i = 0; i < result_fmt_li.length; ++i)
      part_li.push(int16Enc(result_fmt_li[i]))
    return frameBuild(MSG_BIND, byteConcat(part_li))
  },
  'bindEncode'
)
var describeEncode = /* @__PURE__ */ __name(
  (kind, name) =>
    frameBuild(
      MSG_DESCRIBE,
      byteConcat([new Uint8Array([kind]), cstringEnc(name)])
    ),
  'describeEncode'
)
var executeEncode = /* @__PURE__ */ __name(
  (portal, max_row = 0) =>
    frameBuild(
      MSG_EXECUTE,
      byteConcat([cstringEnc(portal), int32Enc(max_row)])
    ),
  'executeEncode'
)
var syncEncode = /* @__PURE__ */ __name(
  () => frameBuild(MSG_SYNC, new Uint8Array(0)),
  'syncEncode'
)
var terminateEncode = /* @__PURE__ */ __name(
  () => frameBuild(MSG_TERMINATE, new Uint8Array(0)),
  'terminateEncode'
)
var passwordEncode = /* @__PURE__ */ __name(
  (password) => frameBuild(MSG_PASSWORD, cstringEnc(String(password))),
  'passwordEncode'
)
var saslInitialEncode = /* @__PURE__ */ __name((mech, data) => {
  const body = utf8Enc.encode(data)
  return frameBuild(
    MSG_PASSWORD,
    byteConcat([cstringEnc(mech), int32Enc(body.length), body])
  )
}, 'saslInitialEncode')
var saslResponseEncode = /* @__PURE__ */ __name(
  (data) => frameBuild(MSG_PASSWORD, utf8Enc.encode(data)),
  'saslResponseEncode'
)
var frameExtract = /* @__PURE__ */ __name((carry, chunk) => {
  const all = carry.length === 0 ? chunk : byteConcat([carry, chunk]),
    view = new DataView(all.buffer, all.byteOffset, all.byteLength),
    msg_li = []
  let off2 = 0
  while (all.length - off2 >= 5) {
    const type = all[off2],
      len = view.getInt32(off2 + 1)
    if (len < 4 || len > MAX_FRAME_BYTE)
      throw pgErr(ERR_PROTOCOL, 'invalid backend frame length ' + len)
    if (all.length - off2 < 1 + len) break
    msg_li.push([type, all.subarray(off2 + 5, off2 + 1 + len)])
    off2 += 1 + len
  }
  return [msg_li, all.subarray(off2)]
}, 'frameExtract')
var authDecode = /* @__PURE__ */ __name((body) => {
  const code = int32Dec(body, 0)
  if (code === AUTH_SASL) {
    const mech_li = []
    let off2 = 4
    while (off2 < body.length && body[off2] !== 0) {
      const [mech, next] = cstringDec(body, off2)
      mech_li.push(mech)
      off2 = next
    }
    return [code, mech_li]
  }
  if (code === AUTH_MD5) return [code, body.slice(4, 8)]
  if (code === AUTH_SASL_CONTINUE || code === AUTH_SASL_FINAL)
    return [code, body.subarray(4)]
  return [code]
}, 'authDecode')
var errorFieldDecode = /* @__PURE__ */ __name((body) => {
  const field_li = []
  let off2 = 0
  while (off2 < body.length) {
    const code = body[off2]
    if (code === 0) break
    const [val, next] = cstringDec(body, off2 + 1)
    field_li.push([String.fromCharCode(code), val])
    off2 = next
  }
  return field_li
}, 'errorFieldDecode')
var rowDescriptionDecode = /* @__PURE__ */ __name((body) => {
  const view = new DataView(body.buffer, body.byteOffset, body.byteLength),
    cnt = view.getInt16(0),
    col_li = []
  let off2 = 2
  for (let i = 0; i < cnt; ++i) {
    const [name, next] = cstringDec(body, off2)
    const base = next
    col_li.push([
      name,
      view.getInt32(base),
      view.getInt16(base + 4),
      view.getInt32(base + 6),
      view.getInt16(base + 10),
      view.getInt32(base + 12),
      view.getInt16(base + 16)
    ])
    off2 = base + 18
  }
  return col_li
}, 'rowDescriptionDecode')
var dataRowDecode = /* @__PURE__ */ __name((body) => {
  const view = new DataView(body.buffer, body.byteOffset, body.byteLength),
    cnt = view.getInt16(0),
    val_li = []
  let off2 = 2
  for (let i = 0; i < cnt; ++i) {
    const len = view.getInt32(off2)
    off2 += 4
    if (len < 0) {
      val_li.push(null)
    } else {
      val_li.push(body.slice(off2, off2 + len))
      off2 += len
    }
  }
  return val_li
}, 'dataRowDecode')
var commandCompleteDecode = /* @__PURE__ */ __name(
  (body) => cstringDec(body, 0)[0],
  'commandCompleteDecode'
)
var cmdTagParse = /* @__PURE__ */ __name((tag) => {
  const part_li = tag.trim().split(' ')
  let idx = part_li.length - 1,
    cnt = 0,
    oid = null
  if (idx >= 1 && /^\d+$/.test(part_li[idx])) {
    cnt = Number.parseInt(part_li[idx], 10)
    if (idx >= 2 && /^\d+$/.test(part_li[idx - 1])) {
      oid = Number.parseInt(part_li[idx - 1], 10)
      --idx
    }
    --idx
  }
  const cmd = part_li.slice(0, idx + 1).join(' ') || tag.trim()
  return [cmd, cnt, oid]
}, 'cmdTagParse')
var errorFieldMap = /* @__PURE__ */ __name((field_li, default_code = null) => {
  const out = []
  for (let i = 0; i < field_li.length; ++i) {
    const [kind, val] = field_li[i]
    if (kind === 'S') out.push(['severity', val])
    else if (kind === 'V') out.push(['severity', val])
    else if (kind === 'C') out.push(['sqlState', val])
    else if (kind === 'M') out.push(['message', val])
    else if (kind === 'D') out.push(['detail', val])
    else if (kind === 'H') out.push(['hint', val])
    else if (kind === 'P') out.push(['position', val])
    else if (kind === 's') out.push(['schema', val])
    else if (kind === 't') out.push(['table', val])
    else if (kind === 'c') out.push(['column', val])
    else if (kind === 'd') out.push(['dataType', val])
    else if (kind === 'n') out.push(['constraint', val])
    else if (kind === 'F') out.push(['file', val])
    else if (kind === 'L') out.push(['line', val])
    else if (kind === 'R') out.push(['routine', val])
  }
  if (!out.some((pair) => pair[0] === 'message'))
    out.push(['message', default_code ?? 'postgres error'])
  return out
}, 'errorFieldMap')

// ../../../../rs/any/anydb/npm/pg/pgAuth.js
init_virtual_unenv_global_polyfill_cloudflare_unenv_preset_node_process()
init_performance2()
init_pgErr()
init_pgUtil()
var subtleGet = /* @__PURE__ */ __name(
  () => globalThis.crypto.subtle,
  'subtleGet'
)
var sha256Bytes = /* @__PURE__ */ __name(
  async (bytes) => new Uint8Array(await subtleGet().digest('SHA-256', bytes)),
  'sha256Bytes'
)
var hmacSha256 = /* @__PURE__ */ __name(async (key_bytes, text) => {
  const key = await subtleGet().importKey(
      'raw',
      key_bytes,
      { name: 'HMAC', hash: 'SHA-256' },
      false,
      ['sign']
    ),
    sig = await subtleGet().sign('HMAC', key, utf8Enc.encode(text))
  return new Uint8Array(sig)
}, 'hmacSha256')
var pbkdf2Sha256 = /* @__PURE__ */ __name(async (password, salt, iter) => {
  const key = await subtleGet().importKey(
      'raw',
      utf8Enc.encode(password),
      'PBKDF2',
      false,
      ['deriveBits']
    ),
    bits = await subtleGet().deriveBits(
      { name: 'PBKDF2', salt, iterations: iter, hash: 'SHA-256' },
      key,
      256
    )
  return new Uint8Array(bits)
}, 'pbkdf2Sha256')
var scramNonceCreate = /* @__PURE__ */ __name(() => {
  const raw = new Uint8Array(18)
  globalThis.crypto.getRandomValues(raw)
  return base64Enc(raw)
}, 'scramNonceCreate')
var scramAttrGet = /* @__PURE__ */ __name((text, key) => {
  const item_li = text.split(',')
  for (let i = 0; i < item_li.length; ++i) {
    const item = item_li[i]
    if (item.startsWith(key + '=')) return item.slice(key.length + 1)
  }
  return null
}, 'scramAttrGet')
var scramFirstBare = /* @__PURE__ */ __name(
  (nonce) => 'n=*,r=' + nonce,
  'scramFirstBare'
)
var scramFirstCreate = /* @__PURE__ */ __name((nonce, header = 'n,,') => {
  const bare = scramFirstBare(nonce)
  return [bare, header + bare]
}, 'scramFirstCreate')
var scramContinue = /* @__PURE__ */ __name(
  async (password, bare, server_first, header = 'n,,', expected_nonce = '') => {
    const server_nonce = scramAttrGet(server_first, 'r'),
      salt_b64 = scramAttrGet(server_first, 's'),
      iter_text = scramAttrGet(server_first, 'i')
    if (!server_nonce || !salt_b64 || !iter_text)
      throw pgErr(ERR_AUTH, 'malformed SCRAM server-first message')
    if (expected_nonce && !server_nonce.startsWith(expected_nonce))
      throw pgErr(ERR_AUTH, 'SCRAM server nonce does not extend client nonce')
    const iter = Number.parseInt(iter_text, 10)
    if (!Number.isInteger(iter) || iter <= 0)
      throw pgErr(ERR_AUTH, 'invalid SCRAM iteration count')
    const salted = await pbkdf2Sha256(password, base64Dec(salt_b64), iter),
      client_key = await hmacSha256(salted, 'Client Key'),
      stored_key = await sha256Bytes(client_key),
      channel2 = base64Enc(utf8Enc.encode(header)),
      without_proof = 'c=' + channel2 + ',r=' + server_nonce,
      auth_msg = bare + ',' + server_first + ',' + without_proof,
      client_sig = await hmacSha256(stored_key, auth_msg),
      proof = base64Enc(xorByte(client_key, client_sig)),
      server_key = await hmacSha256(salted, 'Server Key'),
      server_sig = base64Enc(await hmacSha256(server_key, auth_msg))
    return [without_proof + ',p=' + proof, server_sig]
  },
  'scramContinue'
)
var scramVerify = /* @__PURE__ */ __name((server_final, expected_sig) => {
  const got = scramAttrGet(server_final, 'v')
  if (!got || !expected_sig)
    throw pgErr(ERR_AUTH, 'missing SCRAM server signature')
  let diff = got.length ^ expected_sig.length
  const len = Math.max(got.length, expected_sig.length)
  for (let i = 0; i < len; ++i) {
    const left = i < got.length ? got.charCodeAt(i) : 0,
      right = i < expected_sig.length ? expected_sig.charCodeAt(i) : 0
    diff |= left ^ right
  }
  if (diff !== 0) throw pgErr(ERR_AUTH, 'SCRAM server signature mismatch')
}, 'scramVerify')
var md5PasswordCreate = /* @__PURE__ */ __name((user, password, salt) => {
  const inner = utf8Enc.encode(md5Hex(password + user))
  return 'md5' + md5Hex(byteConcat([inner, salt]))
}, 'md5PasswordCreate')
var cleartextPasswordGet = /* @__PURE__ */ __name(
  (password) => String(password),
  'cleartextPasswordGet'
)

// ../../../../rs/any/anydb/npm/pg/pgType.js
init_virtual_unenv_global_polyfill_cloudflare_unenv_preset_node_process()
init_performance2()
init_pgErr()
init_pgUtil()
var OID_UNKNOWN = 0
var OID_BOOL = 16
var OID_BYTEA = 17
var OID_INT8 = 20
var OID_INT2 = 21
var OID_INT4 = 23
var OID_TEXT = 25
var OID_JSON = 114
var OID_FLOAT4 = 700
var OID_FLOAT8 = 701
var OID_VARCHAR = 1043
var OID_DATE = 1082
var OID_TIMESTAMP = 1114
var OID_TIMESTAMPTZ = 1184
var OID_NUMERIC = 1700
var OID_UUID = 2950
var OID_JSONB = 3802
var FMT_TEXT = 0
var FMT_BINARY = 1
var paramEncode = /* @__PURE__ */ __name((val, oid_hint = OID_UNKNOWN) => {
  if (val === null || val === void 0) return [oid_hint, FMT_TEXT, null]
  if (val instanceof Uint8Array)
    return [oid_hint === OID_UNKNOWN ? OID_BYTEA : oid_hint, FMT_BINARY, val]
  if (val instanceof ArrayBuffer)
    return [
      oid_hint === OID_UNKNOWN ? OID_BYTEA : oid_hint,
      FMT_BINARY,
      new Uint8Array(val)
    ]
  if (typeof val === 'boolean')
    return [OID_BOOL, FMT_TEXT, utf8Enc.encode(val ? 't' : 'f')]
  if (typeof val === 'bigint')
    return [OID_INT8, FMT_TEXT, utf8Enc.encode(val.toString())]
  if (typeof val === 'number') {
    if (Number.isNaN(val)) return [OID_FLOAT8, FMT_TEXT, utf8Enc.encode('NaN')]
    if (!Number.isFinite(val))
      return [
        OID_FLOAT8,
        FMT_TEXT,
        utf8Enc.encode(val > 0 ? 'Infinity' : '-Infinity')
      ]
    const oid =
      Number.isInteger(val) && val >= -2147483648 && val <= 2147483647
        ? OID_INT4
        : OID_FLOAT8
    return [oid, FMT_TEXT, utf8Enc.encode(String(val))]
  }
  if (val instanceof Date)
    return [OID_TIMESTAMPTZ, FMT_TEXT, utf8Enc.encode(val.toISOString())]
  if (typeof val === 'string') return [oid_hint, FMT_TEXT, utf8Enc.encode(val)]
  if (typeof val === 'object') {
    const oid = oid_hint === OID_UNKNOWN ? OID_JSONB : oid_hint
    return [oid, FMT_TEXT, utf8Enc.encode(JSON.stringify(val))]
  }
  throw pgErr(ERR_TYPE, 'unsupported parameter type ' + typeof val)
}, 'paramEncode')
var byteaTextDecode = /* @__PURE__ */ __name((text) => {
  if (text.startsWith('\\x')) return hexDec(text.slice(2))
  const out = []
  for (let i = 0; i < text.length; ++i) {
    if (text[i] !== '\\') {
      out.push(text.charCodeAt(i) & 255)
      continue
    }
    if (text[i + 1] === '\\') {
      out.push(92)
      ++i
    } else if (text[i + 1] === 'x') {
      const val = Number.parseInt(text.slice(i + 2, i + 4), 16)
      if (Number.isNaN(val)) throw pgErr(ERR_TYPE, 'invalid bytea escape')
      out.push(val)
      i += 3
    } else {
      const val = Number.parseInt(text.slice(i + 1, i + 4), 8)
      if (Number.isNaN(val)) throw pgErr(ERR_TYPE, 'invalid bytea octal escape')
      out.push(val)
      i += 3
    }
  }
  return new Uint8Array(out)
}, 'byteaTextDecode')
var int8Decode = /* @__PURE__ */ __name((text) => {
  const big = BigInt(text.trim())
  return big <= 9007199254740991n && big >= -9007199254740991n
    ? Number(big)
    : big.toString()
}, 'int8Decode')
var valDecode = /* @__PURE__ */ __name((oid, fmt, bytes) => {
  if (bytes === null || bytes === void 0) return null
  if (fmt === FMT_BINARY) {
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength)
    if (oid === OID_BOOL) return bytes[0] !== 0
    if (oid === OID_INT2) return view.getInt16(0)
    if (oid === OID_INT4) return view.getInt32(0)
    if (oid === OID_INT8) {
      const big = view.getBigInt64(0)
      return big <= 9007199254740991n && big >= -9007199254740991n
        ? Number(big)
        : big.toString()
    }
    if (oid === OID_FLOAT4) return view.getFloat32(0)
    if (oid === OID_FLOAT8) return view.getFloat64(0)
    if (oid === OID_BYTEA) return bytes.slice()
    if (oid === OID_UUID) {
      const hex = hexEnc(bytes),
        parts = [
          hex.slice(0, 8),
          hex.slice(8, 12),
          hex.slice(12, 16),
          hex.slice(16, 20),
          hex.slice(20)
        ]
      return parts.join('-')
    }
    if (oid === OID_JSON || oid === OID_JSONB)
      return JSON.parse(utf8Dec.decode(bytes))
    return utf8Dec.decode(bytes)
  }
  const text = utf8Dec.decode(bytes)
  if (oid === OID_BOOL) return text === 't' || text === 'true' || text === '1'
  if (oid === OID_INT2 || oid === OID_INT4) return Number.parseInt(text, 10)
  if (oid === OID_INT8) return int8Decode(text)
  if (oid === OID_FLOAT4 || oid === OID_FLOAT8) {
    if (text === 'NaN') return Number.NaN
    if (text === 'Infinity') return Number.POSITIVE_INFINITY
    if (text === '-Infinity') return Number.NEGATIVE_INFINITY
    return Number(text)
  }
  if (oid === OID_NUMERIC) return text.trim()
  if (oid === OID_BYTEA) return byteaTextDecode(text)
  if (oid === OID_JSON || oid === OID_JSONB) return JSON.parse(text)
  if (
    oid === OID_DATE ||
    oid === OID_TIMESTAMP ||
    oid === OID_TIMESTAMPTZ ||
    oid === OID_UUID ||
    oid === OID_TEXT ||
    oid === OID_VARCHAR
  )
    return text
  return text
}, 'valDecode')
var rowDecode = /* @__PURE__ */ __name((col_li, val_li) => {
  if (col_li.length !== val_li.length)
    throw pgErr(ERR_TYPE, 'row column count mismatch')
  const out = []
  for (let i = 0; i < col_li.length; ++i) {
    const col = col_li[i]
    out.push(valDecode(col[3], col[6], val_li[i]))
  }
  return out
}, 'rowDecode')

// ../../../../rs/any/anydb/npm/pg/pgConn.js
init_pgErr()
init_pgUtil()
init_sockIo()
var PG_OPT_HOST = 1
var PG_OPT_PORT = 2
var PG_OPT_USER = 3
var PG_OPT_PASSWORD = 4
var PG_OPT_DATABASE = 5
var PG_OPT_SSL = 6
var PG_OPT_TLS = 7
var PG_OPT_APPLICATION = 8
var PG_OPT_CA = 9
var PG_OPT_INSECURE = 10
var PG_OPT_SOCKET = 11
var SSL_DISABLE = 0
var SSL_PREFER = 1
var SSL_REQUIRE = 2
var CONN_EXTENDED = 0
var CONN_SIMPLE = 1
var CONN_BATCH = 2
var CONN_CLOSE = 3
var errorFromBody = /* @__PURE__ */ __name((body) => {
  const field_li = errorFieldMap(errorFieldDecode(body)),
    extra_li = []
  let message = 'postgres error'
  for (let i = 0; i < field_li.length; ++i) {
    const [key, val] = field_li[i]
    if (key === 'message') message = val
    else extra_li.push([key, val])
  }
  return pgErr(ERR_PG, message, extra_li)
}, 'errorFromBody')
var pgConnOpen = /* @__PURE__ */ __name(async (connect_fn, opt_li) => {
  const user = optGet(opt_li, PG_OPT_USER, 'postgres'),
    password = optGet(opt_li, PG_OPT_PASSWORD, ''),
    database = optGet(opt_li, PG_OPT_DATABASE, user),
    host = optGet(opt_li, PG_OPT_HOST, '127.0.0.1'),
    port = optGet(opt_li, PG_OPT_PORT, 5432),
    ssl_mode = optGet(opt_li, PG_OPT_SSL, SSL_DISABLE),
    use_tls = Boolean(optGet(opt_li, PG_OPT_TLS, false)),
    application = optGet(opt_li, PG_OPT_APPLICATION, ''),
    ca = optGet(opt_li, PG_OPT_CA, void 0),
    insecure = Boolean(optGet(opt_li, PG_OPT_INSECURE, false)),
    injected_sock = optGet(opt_li, PG_OPT_SOCKET, null),
    sock_opt_li = [
      [SOCK_OPT_HOST, host],
      [SOCK_OPT_PORT, port],
      [SOCK_OPT_TLS, use_tls],
      [SOCK_OPT_SERVER_NAME, host],
      [SOCK_OPT_INSECURE, insecure]
    ]
  if (ca !== void 0) sock_opt_li.push([SOCK_OPT_CA, ca])
  if (!injected_sock && typeof connect_fn !== 'function')
    throw pgErr(ERR_CONFIG, 'missing socket connector')
  const sock = injected_sock || (await connect_fn(sock_opt_li))
  let carry = new Uint8Array(0),
    msg_li = [],
    sock_closed = false,
    conn_closed = false,
    chain = Promise.resolve()
  const lock = /* @__PURE__ */ __name(async () => {
    const prev = chain
    let release2
    chain = new Promise((resolve) => {
      release2 = resolve
    })
    await prev
    return release2
  }, 'lock')
  const readChunk = /* @__PURE__ */ __name(async () => {
    const chunk = await sock[SOCK_READ]()
    if (chunk.length === 0) {
      sock_closed = true
      throw pgErr(ERR_CLOSED, 'postgres connection closed')
    }
    return chunk
  }, 'readChunk')
  const readByte = /* @__PURE__ */ __name(async () => {
    if (carry.length === 0) carry = await readChunk()
    const val = carry[0]
    carry = carry.subarray(1)
    return val
  }, 'readByte')
  const readMsg = /* @__PURE__ */ __name(async () => {
    while (msg_li.length === 0) {
      const chunk = await readChunk(),
        [parsed_li, rest] = frameExtract(carry, chunk)
      carry = rest
      for (let i = 0; i < parsed_li.length; ++i) msg_li.push(parsed_li[i])
    }
    return msg_li.shift()
  }, 'readMsg')
  const writeBytes = /* @__PURE__ */ __name(async (bytes) => {
    if (conn_closed) throw pgErr(ERR_CLOSED, 'postgres connection closed')
    await sock[SOCK_WRITE](bytes)
  }, 'writeBytes')
  if (ssl_mode !== SSL_DISABLE) {
    await writeBytes(sslRequestEncode())
    const reply = await readByte()
    if (reply === 83) {
      await sock[SOCK_START_TLS](host)
    } else if (reply === 78) {
      if (ssl_mode === SSL_REQUIRE)
        throw pgErr(ERR_TLS, 'postgres server refused TLS')
    } else {
      throw pgErr(ERR_PROTOCOL, 'unexpected SSLRequest reply byte ' + reply)
    }
  }
  const startup_param_li = [
    ['user', user],
    ['database', database],
    ['client_encoding', 'UTF8']
  ]
  if (application) startup_param_li.push(['application_name', application])
  await writeBytes(startupEncode(startup_param_li))
  let auth_ok = false,
    scram_bare = '',
    scram_nonce = '',
    scram_expected_sig = '',
    scram_verified = false
  while (true) {
    const [type, body] = await readMsg()
    if (type === MSG_AUTHENTICATION) {
      const [auth_code, extra] = authDecode(body)
      if (auth_code === AUTH_OK) {
        if (scram_expected_sig && !scram_verified)
          throw pgErr(
            ERR_AUTH,
            'server completed authentication without SCRAM proof'
          )
        auth_ok = true
      } else if (auth_code === AUTH_CLEARTEXT) {
        await writeBytes(passwordEncode(cleartextPasswordGet(password)))
      } else if (auth_code === AUTH_MD5) {
        await writeBytes(
          passwordEncode(md5PasswordCreate(user, password, extra))
        )
      } else if (auth_code === AUTH_SASL) {
        if (!extra.includes('SCRAM-SHA-256'))
          throw pgErr(ERR_AUTH, 'server offered no supported SASL mechanism')
        scram_nonce = scramNonceCreate()
        const [bare, full] = scramFirstCreate(scram_nonce)
        scram_bare = bare
        await writeBytes(saslInitialEncode('SCRAM-SHA-256', full))
      } else if (auth_code === AUTH_SASL_CONTINUE) {
        const [client_final, server_sig] = await scramContinue(
          password,
          scram_bare,
          utf8Dec.decode(extra),
          'n,,',
          scram_nonce
        )
        scram_expected_sig = server_sig
        await writeBytes(saslResponseEncode(client_final))
      } else if (auth_code === AUTH_SASL_FINAL) {
        scramVerify(utf8Dec.decode(extra), scram_expected_sig)
        scram_verified = true
      } else {
        throw pgErr(ERR_AUTH, 'unsupported authentication method ' + auth_code)
      }
    } else if (type === MSG_PARAMETER_STATUS || type === MSG_BACKEND_KEY_DATA) {
      continue
    } else if (type === MSG_NOTICE_RESPONSE) {
      continue
    } else if (type === MSG_ERROR_RESPONSE) {
      throw errorFromBody(body)
    } else if (type === MSG_READY_FOR_QUERY) {
      if (!auth_ok)
        throw pgErr(ERR_AUTH, 'ready for query before authentication')
      break
    } else {
      throw pgErr(ERR_PROTOCOL, 'unexpected startup message type ' + type)
    }
  }
  const simpleRun = /* @__PURE__ */ __name(async (sql) => {
    await writeBytes(queryEncode(sql))
    let cur_col_li = [],
      cur_row_li = [],
      result_li = [],
      saved_err = null
    while (true) {
      const [type, body] = await readMsg()
      if (type === MSG_ROW_DESCRIPTION) {
        cur_col_li = rowDescriptionDecode(body)
        cur_row_li = []
      } else if (type === MSG_DATA_ROW) {
        cur_row_li.push(rowDecode(cur_col_li, dataRowDecode(body)))
      } else if (type === MSG_COMMAND_COMPLETE) {
        result_li.push([cur_col_li, cur_row_li, commandCompleteDecode(body)])
        cur_col_li = []
        cur_row_li = []
      } else if (type === MSG_EMPTY_QUERY_RESPONSE) {
        result_li.push([[], [], 'EMPTY'])
      } else if (type === MSG_ERROR_RESPONSE) {
        saved_err = errorFromBody(body)
      } else if (type === MSG_NOTICE_RESPONSE) {
        continue
      } else if (type === MSG_READY_FOR_QUERY) {
        break
      } else if (
        type === MSG_PARSE_COMPLETE ||
        type === MSG_BIND_COMPLETE ||
        type === MSG_CLOSE_COMPLETE ||
        type === MSG_NO_DATA
      ) {
        continue
      } else {
        throw pgErr(
          ERR_PROTOCOL,
          'unexpected simple query message type ' + type
        )
      }
    }
    if (saved_err) throw saved_err
    return result_li
  }, 'simpleRun')
  const extendedRun = /* @__PURE__ */ __name(async (sql, val_li = []) => {
    const enc_li = val_li.map((val) => paramEncode(val)),
      oid_li = enc_li.map((item) => item[0]),
      fmt_li = enc_li.map((item) => item[1]),
      bytes_li = enc_li.map((item) => item[2]),
      payload = byteConcat([
        parseEncode('', sql, oid_li),
        bindEncode('', '', fmt_li, bytes_li, []),
        describeEncode(DESCRIBE_PORTAL, ''),
        executeEncode('', 0),
        syncEncode()
      ])
    await writeBytes(payload)
    let col_li = [],
      row_li = [],
      tag = '',
      saved_err = null
    while (true) {
      const [type, body] = await readMsg()
      if (type === MSG_ROW_DESCRIPTION) {
        col_li = rowDescriptionDecode(body)
      } else if (type === MSG_DATA_ROW) {
        row_li.push(rowDecode(col_li, dataRowDecode(body)))
      } else if (type === MSG_COMMAND_COMPLETE) {
        tag = commandCompleteDecode(body)
      } else if (type === MSG_ERROR_RESPONSE) {
        saved_err = errorFromBody(body)
      } else if (type === MSG_READY_FOR_QUERY) {
        break
      } else if (
        type === MSG_PARSE_COMPLETE ||
        type === MSG_BIND_COMPLETE ||
        type === MSG_NO_DATA ||
        type === MSG_EMPTY_QUERY_RESPONSE ||
        type === MSG_NOTICE_RESPONSE ||
        type === MSG_PARAMETER_STATUS
      ) {
        continue
      } else {
        throw pgErr(
          ERR_PROTOCOL,
          'unexpected extended query message type ' + type
        )
      }
    }
    if (saved_err) throw saved_err
    return [col_li, row_li, tag]
  }, 'extendedRun')
  const withLock = /* @__PURE__ */ __name(async (fn) => {
    const release2 = await lock()
    try {
      return await fn()
    } finally {
      release2()
    }
  }, 'withLock')
  const extended = /* @__PURE__ */ __name(
    (sql, val_li = []) => withLock(() => extendedRun(sql, val_li)),
    'extended'
  )
  const simple = /* @__PURE__ */ __name(
    (sql) => withLock(() => simpleRun(sql)),
    'simple'
  )
  const batch = /* @__PURE__ */ __name(
    (item_li) =>
      withLock(async () => {
        await simpleRun('BEGIN')
        const out_li = []
        try {
          for (let i = 0; i < item_li.length; ++i) {
            const [sql, val_li] = item_li[i]
            out_li.push(await extendedRun(sql, val_li))
          }
          await simpleRun('COMMIT')
          return out_li
        } catch (err) {
          try {
            await simpleRun('ROLLBACK')
          } catch {}
          throw err
        }
      }),
    'batch'
  )
  const close = /* @__PURE__ */ __name(async () => {
    if (conn_closed) return
    conn_closed = true
    if (!sock_closed) {
      try {
        await sock[SOCK_WRITE](terminateEncode())
      } catch {}
      try {
        await sock[SOCK_END]()
      } catch {}
    }
    try {
      await sock[SOCK_CLOSE]()
    } catch {}
  }, 'close')
  return [extended, simple, batch, close]
}, 'pgConnOpen')

// ../../../../rs/any/anydb/npm/pg/envWorkerd.js
init_pgErr()

// ../../../../rs/any/anydb/npm/pg/pgUrl.js
init_virtual_unenv_global_polyfill_cloudflare_unenv_preset_node_process()
init_performance2()
init_pgErr()
var SSL_MODE_DISABLE = SSL_DISABLE
var SSL_MODE_PREFER = SSL_PREFER
var SSL_MODE_REQUIRE = SSL_REQUIRE
var decodePart = /* @__PURE__ */ __name((text) => {
  if (!text) return ''
  try {
    return decodeURIComponent(text)
  } catch {
    return text
  }
}, 'decodePart')
var pgOptMerge = /* @__PURE__ */ __name((base_li, opt_li) => {
  const out = base_li.map((pair) => [pair[0], pair[1]])
  for (let i = 0; i < opt_li.length; ++i) {
    const [key, val] = opt_li[i]
    const idx = out.findIndex((pair) => pair[0] === key)
    if (idx >= 0) out[idx][1] = val
    else out.push([key, val])
  }
  return out
}, 'pgOptMerge')
var pgUrlParse = /* @__PURE__ */ __name(
  (url_text, default_ssl = SSL_MODE_DISABLE) => {
    if (typeof url_text !== 'string' || url_text.length === 0)
      throw pgErr(ERR_CONFIG, 'invalid PostgreSQL connection URL')
    const url = new URL(url_text),
      scheme = url.protocol.slice(0, -1),
      ssl_param = (url.searchParams.get('sslmode') || '').toLowerCase(),
      host = url.hostname.replace(/^\[|\]$/g, ''),
      port = url.port ? Number(url.port) : 5432,
      user = decodePart(url.username) || 'postgres',
      password = decodePart(url.password),
      database = decodePart(url.pathname.slice(1)) || user,
      opt_li = [
        [PG_OPT_HOST, host],
        [PG_OPT_PORT, port],
        [PG_OPT_USER, user],
        [PG_OPT_PASSWORD, password],
        [PG_OPT_DATABASE, database]
      ]
    if (scheme !== 'postgres' && scheme !== 'postgresql')
      throw pgErr(ERR_CONFIG, 'unsupported URL scheme: ' + scheme)
    if (ssl_param === 'disable') opt_li.push([PG_OPT_SSL, SSL_MODE_DISABLE])
    else if (
      ssl_param === 'require' ||
      ssl_param === 'verify-ca' ||
      ssl_param === 'verify-full'
    )
      opt_li.push([PG_OPT_SSL, SSL_MODE_REQUIRE])
    else if (ssl_param === 'prefer' || ssl_param === 'allow')
      opt_li.push([PG_OPT_SSL, SSL_MODE_PREFER])
    else opt_li.push([PG_OPT_SSL, default_ssl])
    const app = url.searchParams.get('application_name')
    if (app) opt_li.push([PG_OPT_APPLICATION, app])
    return opt_li
  },
  'pgUrlParse'
)
var pgTargetOptResolve = /* @__PURE__ */ __name(
  (target, opt_li, default_ssl = SSL_MODE_DISABLE) => {
    if (typeof target === 'string')
      return pgOptMerge(pgUrlParse(target, default_ssl), opt_li)
    if (target && typeof target.connectionString === 'string')
      return pgOptMerge(
        pgUrlParse(target.connectionString, default_ssl),
        opt_li
      )
    if (target && (target.host || target.hostname)) {
      const out = [
        [PG_OPT_HOST, target.host || target.hostname],
        [PG_OPT_PORT, Number(target.port || 5432)],
        [PG_OPT_USER, target.user || target.username || 'postgres'],
        [PG_OPT_PASSWORD, target.password || ''],
        [PG_OPT_DATABASE, target.database || target.user || 'postgres']
      ]
      if (target.ssl === 'require' || target.ssl === true)
        out.push([PG_OPT_SSL, SSL_MODE_REQUIRE])
      else if (target.ssl === 'disable' || target.ssl === false)
        out.push([PG_OPT_SSL, SSL_MODE_DISABLE])
      else out.push([PG_OPT_SSL, default_ssl])
      return pgOptMerge(out, opt_li)
    }
    throw pgErr(ERR_CONFIG, 'invalid PostgreSQL connection target')
  },
  'pgTargetOptResolve'
)

// ../../../../rs/any/anydb/npm/pg/d1Wrap.js
init_virtual_unenv_global_polyfill_cloudflare_unenv_preset_node_process()
init_performance2()
init_pgErr()
init_pgUtil()
var STMT_SPEC = /* @__PURE__ */ Symbol('anydbStmtSpec')
var RAW_OPT_COLUMN_NAMES = 1
var ASYNC_DISPOSE =
  Symbol.asyncDispose ?? /* @__PURE__ */ Symbol.for('Symbol.asyncDispose')
var isD1Binding = /* @__PURE__ */ __name(
  (target) => Boolean(target) && typeof target.prepare === 'function',
  'isD1Binding'
)
var metaNormalize = /* @__PURE__ */ __name(
  (meta, row_cnt, default_changes = 0) => {
    const src = meta || {}
    return {
      duration: typeof src.duration === 'number' ? src.duration : 0,
      changes: typeof src.changes === 'number' ? src.changes : default_changes,
      last_row_id: src.last_row_id === void 0 ? null : src.last_row_id,
      rows_read: typeof src.rows_read === 'number' ? src.rows_read : row_cnt,
      rows_written:
        typeof src.rows_written === 'number'
          ? src.rows_written
          : default_changes
    }
  },
  'metaNormalize'
)
var pgMetaFrom = /* @__PURE__ */ __name((row_cnt, tag, duration) => {
  const [cmd, cnt, oid] = cmdTagParse(tag || ''),
    upper = String(cmd).toUpperCase(),
    written =
      upper === 'INSERT' ||
      upper === 'UPDATE' ||
      upper === 'DELETE' ||
      upper === 'MERGE' ||
      upper === 'COPY'
  return {
    duration,
    changes: written ? cnt : 0,
    last_row_id: oid,
    rows_read: row_cnt,
    rows_written: written ? cnt : 0
  }
}, 'pgMetaFrom')
var colsNameGet = /* @__PURE__ */ __name(
  (col_li) => col_li.map((col) => col[0]),
  'colsNameGet'
)
var rowsObjectBuild = /* @__PURE__ */ __name((col_li, row_li) => {
  const name_li = colsNameGet(col_li)
  return row_li.map((row) =>
    Object.fromEntries(name_li.map((name, idx) => [name, row[idx]]))
  )
}, 'rowsObjectBuild')
var pgAllResult = /* @__PURE__ */ __name((res, duration) => {
  const [col_li, row_li, tag] = res,
    rows = rowsObjectBuild(col_li, row_li)
  return {
    success: true,
    results: rows,
    meta: pgMetaFrom(rows.length, tag, duration)
  }
}, 'pgAllResult')
var rawColumnNamesGet = /* @__PURE__ */ __name((opt_li) => {
  if (!opt_li) return false
  if (Array.isArray(opt_li))
    return Boolean(optGet(opt_li, RAW_OPT_COLUMN_NAMES, false))
  return Boolean(opt_li.columnNames)
}, 'rawColumnNamesGet')
var inprocNativeStmt = /* @__PURE__ */ __name((binding2, sql, param_li) => {
  const prepared = binding2.prepare(sql)
  return param_li.length > 0 ? prepared.bind(...param_li) : prepared
}, 'inprocNativeStmt')
var inprocAllNormalize = /* @__PURE__ */ __name((raw) => {
  if (Array.isArray(raw))
    return {
      success: true,
      results: raw,
      meta: metaNormalize(null, raw.length)
    }
  const result_li = raw?.results ?? raw?.rows ?? [],
    meta = metaNormalize(raw?.meta, result_li.length)
  return { success: raw?.success !== false, results: result_li, meta }
}, 'inprocAllNormalize')
var inprocAll = /* @__PURE__ */ __name(async (binding2, sql, param_li) => {
  const stmt = inprocNativeStmt(binding2, sql, param_li)
  if (typeof stmt.all === 'function')
    return inprocAllNormalize(await stmt.all())
  if (typeof stmt.raw === 'function') {
    const row_li = await stmt.raw()
    return {
      success: true,
      results: row_li,
      meta: metaNormalize(null, row_li.length)
    }
  }
  throw pgErr(ERR_CONFIG, 'binding statement has no all() or raw()')
}, 'inprocAll')
var inprocRaw = /* @__PURE__ */ __name(
  async (binding2, sql, param_li, opt_li) => {
    const stmt = inprocNativeStmt(binding2, sql, param_li),
      with_names = rawColumnNamesGet(opt_li)
    if (typeof stmt.raw === 'function') {
      const row_li2 = await stmt.raw(
        with_names ? { columnNames: true } : void 0
      )
      if (Array.isArray(row_li2)) return row_li2
    }
    const res = await inprocAll(binding2, sql, param_li),
      row_li = res.results.map((row) =>
        Array.isArray(row) ? row : Object.values(row)
      )
    if (with_names) {
      const first = row_li[0]
      if (first) row_li.unshift(Object.keys(res.results[0]))
    }
    return row_li
  },
  'inprocRaw'
)
var inprocFirst = /* @__PURE__ */ __name(
  async (binding2, sql, param_li, col) => {
    const res = await inprocAll(binding2, sql, param_li),
      row = res.results[0]
    if (row === void 0) return null
    if (col === void 0) return row
    if (Array.isArray(row)) return row[col] ?? null
    return row[col] ?? null
  },
  'inprocFirst'
)
var inprocRun = /* @__PURE__ */ __name(async (binding2, sql, param_li) => {
  const stmt = inprocNativeStmt(binding2, sql, param_li)
  if (typeof stmt.run === 'function') {
    const raw = await stmt.run(),
      meta = metaNormalize(raw?.meta, 0, raw?.meta?.changes ?? 0)
    return { success: raw?.success !== false, results: [], meta }
  }
  const res = await inprocAll(binding2, sql, param_li)
  return { success: res.success, results: [], meta: res.meta }
}, 'inprocRun')
var inprocExecRaw = /* @__PURE__ */ __name(async (binding2, sql) => {
  if (typeof binding2.exec === 'function') {
    const res = await binding2.exec(sql)
    return {
      count: typeof res?.count === 'number' ? res.count : 0,
      duration: typeof res?.duration === 'number' ? res.duration : 0
    }
  }
  const stmt = inprocNativeStmt(binding2, sql, [])
  if (typeof stmt.run === 'function') await stmt.run()
  else if (typeof stmt.all === 'function') await stmt.all()
  return { count: 1, duration: 0 }
}, 'inprocExecRaw')
var stmtMake = /* @__PURE__ */ __name((ops, sql, param_li) => {
  const stmt = {
    bind: /* @__PURE__ */ __name(
      (...next_li) => stmtMake(ops, sql, next_li),
      'bind'
    ),
    all: /* @__PURE__ */ __name(() => ops[0](sql, param_li), 'all'),
    first: /* @__PURE__ */ __name((col) => ops[1](sql, param_li, col), 'first'),
    raw: /* @__PURE__ */ __name(
      (opt_li) => ops[2](sql, param_li, opt_li),
      'raw'
    ),
    run: /* @__PURE__ */ __name(() => ops[3](sql, param_li), 'run')
  }
  Object.defineProperty(stmt, STMT_SPEC, {
    value: [sql, param_li],
    enumerable: false
  })
  return stmt
}, 'stmtMake')
var stmtSpecGet = /* @__PURE__ */ __name((stmt) => {
  const spec = stmt?.[STMT_SPEC]
  if (!Array.isArray(spec))
    throw pgErr(ERR_CONFIG, 'batch item is not a prepared statement')
  return spec
}, 'stmtSpecGet')
var inprocBatch = /* @__PURE__ */ __name(async (binding2, stmt_li) => {
  if (stmt_li.length === 0) return []
  if (typeof binding2.batch === 'function') {
    const native_li = stmt_li.map((stmt) => {
      const [sql, param_li] = stmtSpecGet(stmt)
      return inprocNativeStmt(binding2, sql, param_li)
    })
    const res_li = await binding2.batch(native_li)
    return res_li.map((res) => inprocAllNormalize(res))
  }
  if (typeof binding2.begin === 'function') {
    return await binding2.begin(async (tx_raw) => {
      const tx = wrapInProcessInternal(tx_raw, false, null),
        out_li2 = []
      for (let i = 0; i < stmt_li.length; ++i) {
        const [sql, param_li] = stmtSpecGet(stmt_li[i])
        out_li2.push(
          await tx
            .prepare(sql)
            .bind(...param_li)
            .all()
        )
      }
      return out_li2
    })
  }
  const out_li = []
  for (let i = 0; i < stmt_li.length; ++i) {
    const [sql, param_li] = stmtSpecGet(stmt_li[i])
    out_li.push(await inprocAll(binding2, sql, param_li))
  }
  return out_li
}, 'inprocBatch')
var wrapInProcessInternal = /* @__PURE__ */ __name(
  (binding2, allow_tx, close_fn) => {
    let closed = false
    const assertOpen = /* @__PURE__ */ __name(() => {
      if (closed) throw pgErr(ERR_CLOSED, 'database handle closed')
    }, 'assertOpen')
    const all = /* @__PURE__ */ __name(async (sql, param_li) => {
      assertOpen()
      return inprocAll(binding2, sql, param_li)
    }, 'all')
    const first = /* @__PURE__ */ __name(async (sql, param_li, col) => {
      assertOpen()
      return inprocFirst(binding2, sql, param_li, col)
    }, 'first')
    const raw = /* @__PURE__ */ __name(async (sql, param_li, opt_li) => {
      assertOpen()
      return inprocRaw(binding2, sql, param_li, opt_li)
    }, 'raw')
    const run = /* @__PURE__ */ __name(async (sql, param_li) => {
      assertOpen()
      return inprocRun(binding2, sql, param_li)
    }, 'run')
    const op_li = [all, first, raw, run]
    const db = {
      prepare: /* @__PURE__ */ __name(
        (sql) => stmtMake(op_li, sql, []),
        'prepare'
      ),
      batch: /* @__PURE__ */ __name(async (stmt_li) => {
        assertOpen()
        return inprocBatch(binding2, stmt_li)
      }, 'batch'),
      exec: /* @__PURE__ */ __name(async (sql) => {
        assertOpen()
        return inprocExecRaw(binding2, sql)
      }, 'exec'),
      begin: /* @__PURE__ */ __name(async (fn) => {
        assertOpen()
        if (!allow_tx)
          throw pgErr(ERR_CONFIG, 'nested transaction is not supported')
        if (typeof binding2.begin === 'function') {
          return await binding2.begin(async (tx_raw) => {
            const tx = wrapInProcessInternal(tx_raw, false, null)
            return await fn(tx)
          })
        }
        await inprocExecRaw(binding2, 'BEGIN')
        try {
          const res = await fn(wrapInProcessInternal(binding2, false, null))
          await inprocExecRaw(binding2, 'COMMIT')
          return res
        } catch (err) {
          try {
            await inprocExecRaw(binding2, 'ROLLBACK')
          } catch (roll_err) {
            err.cause = roll_err
          }
          throw err
        }
      }, 'begin'),
      end: /* @__PURE__ */ __name(async () => {
        if (closed) return
        closed = true
        if (close_fn) await close_fn()
        else if (typeof binding2.end === 'function') await binding2.end()
      }, 'end')
    }
    db[ASYNC_DISPOSE] = () => db.end()
    return db
  },
  'wrapInProcessInternal'
)
var wrapPgInternal = /* @__PURE__ */ __name((conn, allow_tx) => {
  let closed = false
  const assertOpen = /* @__PURE__ */ __name(() => {
    if (closed) throw pgErr(ERR_CLOSED, 'database handle closed')
  }, 'assertOpen')
  const all = /* @__PURE__ */ __name(async (sql, param_li) => {
    assertOpen()
    const started = Date.now(),
      res = await conn[CONN_EXTENDED](sql, param_li)
    return pgAllResult(res, Date.now() - started)
  }, 'all')
  const first = /* @__PURE__ */ __name(async (sql, param_li, col) => {
    assertOpen()
    const res = await conn[CONN_EXTENDED](sql, param_li),
      [col_li, row_li] = res,
      row = row_li[0]
    if (row === void 0) return null
    if (col === void 0)
      return Object.fromEntries(
        col_li.map((item, idx2) => [item[0], row[idx2]])
      )
    const idx = col_li.findIndex((item) => item[0] === col)
    return idx >= 0 ? (row[idx] ?? null) : null
  }, 'first')
  const raw = /* @__PURE__ */ __name(async (sql, param_li, opt_li) => {
    assertOpen()
    const res = await conn[CONN_EXTENDED](sql, param_li),
      [col_li, row_li] = res,
      out_li = row_li.map((row) => row.slice())
    if (rawColumnNamesGet(opt_li)) out_li.unshift(colsNameGet(col_li))
    return out_li
  }, 'raw')
  const run = /* @__PURE__ */ __name(async (sql, param_li) => {
    assertOpen()
    const started = Date.now(),
      res = await conn[CONN_EXTENDED](sql, param_li)
    return {
      success: true,
      results: [],
      meta: pgMetaFrom(0, res[2], Date.now() - started)
    }
  }, 'run')
  const op_li = [all, first, raw, run]
  const db = {
    prepare: /* @__PURE__ */ __name(
      (sql) => stmtMake(op_li, sql, []),
      'prepare'
    ),
    batch: /* @__PURE__ */ __name(async (stmt_li) => {
      assertOpen()
      if (stmt_li.length === 0) return []
      const item_li = stmt_li.map((stmt) => stmtSpecGet(stmt)),
        started = Date.now(),
        res_li = await conn[CONN_BATCH](item_li),
        total = Date.now() - started,
        each = Math.floor(total / Math.max(1, res_li.length))
      return res_li.map((res) => pgAllResult(res, each))
    }, 'batch'),
    exec: /* @__PURE__ */ __name(async (sql) => {
      assertOpen()
      const started = Date.now(),
        res_li = await conn[CONN_SIMPLE](sql),
        count = res_li.filter((item) => item[2] !== 'EMPTY').length
      return { count, duration: Date.now() - started }
    }, 'exec'),
    begin: /* @__PURE__ */ __name(async (fn) => {
      assertOpen()
      if (!allow_tx)
        throw pgErr(ERR_CONFIG, 'nested transaction is not supported')
      await conn[CONN_SIMPLE]('BEGIN')
      try {
        const res = await fn(wrapPgInternal(conn, false))
        await conn[CONN_SIMPLE]('COMMIT')
        return res
      } catch (err) {
        try {
          await conn[CONN_SIMPLE]('ROLLBACK')
        } catch (roll_err) {
          err.cause = roll_err
        }
        throw err
      }
    }, 'begin'),
    end: /* @__PURE__ */ __name(async () => {
      if (closed) return
      closed = true
      await conn[CONN_CLOSE]()
    }, 'end')
  }
  db[ASYNC_DISPOSE] = () => db.end()
  return db
}, 'wrapPgInternal')
var d1WrapPg = /* @__PURE__ */ __name(
  (conn) => wrapPgInternal(conn, true),
  'd1WrapPg'
)
var d1WrapInProcess = /* @__PURE__ */ __name((binding2) => {
  if (!isD1Binding(binding2))
    throw pgErr(ERR_CONFIG, 'target is not a D1-style binding')
  return wrapInProcessInternal(binding2, true, null)
}, 'd1WrapInProcess')

// ../../../../rs/any/anydb/npm/pg/envWorkerd.js
var pgOpen = /* @__PURE__ */ __name(async (target, opt_li = []) => {
  if (isD1Binding(target)) return d1WrapInProcess(target)
  const resolved = pgTargetOptResolve(target, opt_li, SSL_MODE_PREFER),
    { sockCfConnect: sockCfConnect2 } = await Promise.resolve().then(
      () => (init_sockCf(), sockCf_exports)
    ),
    conn = await pgConnOpen(sockCfConnect2, resolved)
  return d1WrapPg(conn)
}, 'pgOpen')

// src/index.js
var index_default = {
  async fetch(_req, env2) {
    const db = await pgOpen(env2.OPS)
    const res = await db.prepare('SELECT 1 AS one').raw()
    if (env2.ASSETS) await env2.ASSETS.put('fetch.txt', JSON.stringify(res))
    return new Response('wrangler-ok:' + res[0][0])
  },
  async scheduled(_ctrl, env2) {
    if (env2.ASSETS) await env2.ASSETS.put('sched.txt', 'wrangler-cron')
  },
  async trigger(event, env2) {
    if (env2.ASSETS)
      await env2.ASSETS.put('evt-' + event.event_id + '.txt', event.payload)
    return { status: 'ack' }
  }
}
export { index_default as default }
//# sourceMappingURL=index.js.map
