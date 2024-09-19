use deno_core;

deno_core::extension!(
    bootstrap,
    esm_entry_point = "ext:bootstrap/bootstrap/bootstrap.js",
    esm = ["bootstrap/bootstrap.js"],
);
