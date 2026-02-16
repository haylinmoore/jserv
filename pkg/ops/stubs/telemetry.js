// Stub for ext:deno_telemetry/telemetry.ts
// No-op implementations for use outside the full Deno runtime.
function builtinTracer(_name) {
  return {
    startSpan() {
      return { end() {} };
    },
  };
}
class ContextManager {
  constructor() {}
  active() {
    return {};
  }
}
function enterSpan(_span) {}
const PROPAGATORS = {
  inject(_carrier, _context) {},
  extract(_carrier) {
    return {};
  },
};
function restoreSnapshot(_snapshot) {}
const TRACING_ENABLED = false;
export {
  builtinTracer,
  ContextManager,
  enterSpan,
  PROPAGATORS,
  restoreSnapshot,
  TRACING_ENABLED,
};
