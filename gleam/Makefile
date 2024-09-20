all: runner serve_example

runner:
	gleam build
	rollup build/dev/javascript/gleamrunner/runner.mjs --file runner.bundle.js --format es
	sed 's/export { main };/main();/' runner.bundle.js > tmp && mv tmp runner.bundle.js

serve_example:
	gleam build
	rollup build/dev/javascript/gleamrunner/serve_example.mjs --file serve_example.bundle.js --format es
