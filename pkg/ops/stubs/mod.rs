use deno_core::extension;

extension!(
    deno_telemetry,
    esm = [
        dir "stubs",
        "ext:deno_telemetry/telemetry.ts" = "telemetry.js",
        "ext:deno_telemetry/util.ts" = "util.js",
    ],
);
