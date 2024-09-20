## Usage
```bash
npm install rollup --save-dev
cd gleam
make # Build the gleam side
cd ..
cd bin/http-simple
cargo run -- ../../gleam/serve_example.bundle.js # profit?
```
