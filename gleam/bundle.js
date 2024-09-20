import { serve } from 'ttoef:/user.js';

// Values marked with @internal are not part of the public API and may change
// without notice.

class CustomType {
  withFields(fields) {
    let properties = Object.keys(this).map((label) =>
      label in fields ? fields[label] : this[label],
    );
    return new this.constructor(...properties);
  }
}

class List {
  static fromArray(array, tail) {
    let t = tail || new Empty();
    for (let i = array.length - 1; i >= 0; --i) {
      t = new NonEmpty(array[i], t);
    }
    return t;
  }

  [Symbol.iterator]() {
    return new ListIterator(this);
  }

  toArray() {
    return [...this];
  }

  // @internal
  atLeastLength(desired) {
    for (let _ of this) {
      if (desired <= 0) return true;
      desired--;
    }
    return desired <= 0;
  }

  // @internal
  hasLength(desired) {
    for (let _ of this) {
      if (desired <= 0) return false;
      desired--;
    }
    return desired === 0;
  }

  countLength() {
    let length = 0;
    for (let _ of this) length++;
    return length;
  }
}

// @internal
function prepend(element, tail) {
  return new NonEmpty(element, tail);
}

function toList(elements, tail) {
  return List.fromArray(elements, tail);
}

// @internal
class ListIterator {
  #current;

  constructor(current) {
    this.#current = current;
  }

  next() {
    if (this.#current instanceof Empty) {
      return { done: true };
    } else {
      let { head, tail } = this.#current;
      this.#current = tail;
      return { value: head, done: false };
    }
  }
}

class Empty extends List {}

class NonEmpty extends List {
  constructor(head, tail) {
    super();
    this.head = head;
    this.tail = tail;
  }
}

class BitArray {
  constructor(buffer) {
    if (!(buffer instanceof Uint8Array)) {
      throw "BitArray can only be constructed from a Uint8Array";
    }
    this.buffer = buffer;
  }

  // @internal
  get length() {
    return this.buffer.length;
  }

  // @internal
  byteAt(index) {
    return this.buffer[index];
  }

  // @internal
  floatFromSlice(start, end, isBigEndian) {
    return byteArrayToFloat(this.buffer, start, end, isBigEndian);
  }

  // @internal
  intFromSlice(start, end, isBigEndian, isSigned) {
    return byteArrayToInt(this.buffer, start, end, isBigEndian, isSigned);
  }

  // @internal
  binaryFromSlice(start, end) {
    return new BitArray(this.buffer.slice(start, end));
  }

  // @internal
  sliceAfter(index) {
    return new BitArray(this.buffer.slice(index));
  }
}

// @internal
function toBitArray(segments) {
  let size = (segment) =>
    segment instanceof Uint8Array ? segment.byteLength : 1;
  let bytes = segments.reduce((acc, segment) => acc + size(segment), 0);
  let view = new DataView(new ArrayBuffer(bytes));
  let cursor = 0;
  for (let segment of segments) {
    if (segment instanceof Uint8Array) {
      new Uint8Array(view.buffer).set(segment, cursor);
      cursor += segment.byteLength;
    } else {
      view.setInt8(cursor, segment);
      cursor++;
    }
  }
  return new BitArray(new Uint8Array(view.buffer));
}

// @internal
function byteArrayToInt(byteArray, start, end, isBigEndian, isSigned) {
  let value = 0;

  // Read bytes as an unsigned integer value
  if (isBigEndian) {
    for (let i = start; i < end; i++) {
      value = value * 256 + byteArray[i];
    }
  } else {
    for (let i = end - 1; i >= start; i--) {
      value = value * 256 + byteArray[i];
    }
  }

  if (isSigned) {
    const byteSize = end - start;

    const highBit = 2 ** (byteSize * 8 - 1);

    // If the high bit is set and this is a signed integer, reinterpret as
    // two's complement
    if (value >= highBit) {
      value -= highBit * 2;
    }
  }

  return value;
}

// @internal
function byteArrayToFloat(byteArray, start, end, isBigEndian) {
  const view = new DataView(byteArray.buffer);

  const byteSize = end - start;

  if (byteSize === 8) {
    return view.getFloat64(start, !isBigEndian)
  } else if (byteSize === 4) {
    return view.getFloat32(start, !isBigEndian)
  } else {
    const msg = `Sized floats must be 32-bit or 64-bit on JavaScript, got size of ${byteSize * 8} bits`;
    throw new globalThis.Error(msg);
  }
}

// @internal
function stringBits(string) {
  return new TextEncoder().encode(string);
}

class Result extends CustomType {
  // @internal
  static isResult(data) {
    return data instanceof Result;
  }
}

class Ok extends Result {
  constructor(value) {
    super();
    this[0] = value;
  }

  // @internal
  isOk() {
    return true;
  }
}

class Error extends Result {
  constructor(detail) {
    super();
    this[0] = detail;
  }

  // @internal
  isOk() {
    return false;
  }
}

class None extends CustomType {}

function to_string$3(x) {
  return to_string(x);
}

function unwrap(result, default$) {
  if (result.isOk()) {
    let v = result[0];
    return v;
  } else {
    return default$;
  }
}

function from_string$1(string) {
  return identity(string);
}

function to_string$2(builder) {
  return identity(builder);
}

function to_string$1(bits) {
  return bit_array_to_string(bits);
}

const Nil = undefined;

function identity(x) {
  return x;
}

function to_string(term) {
  return term.toString();
}

function bit_array_from_string(string) {
  return toBitArray([stringBits(string)]);
}

function bit_array_concat(bit_arrays) {
  return toBitArray(bit_arrays.toArray().map((b) => b.buffer));
}

function console_log(term) {
  console.log(term);
}

function bit_array_to_string(bit_array) {
  try {
    const decoder = new TextDecoder("utf-8", { fatal: true });
    return new Ok(decoder.decode(bit_array.buffer));
  } catch {
    return new Error(Nil);
  }
}

function print$1(string) {
  if (typeof process === "object") {
    process.stdout.write(string); // We can write without a trailing newline
  } else if (typeof Deno === "object") {
    Deno.stdout.writeSync(new TextEncoder().encode(string)); // We can write without a trailing newline
  } else {
    console.log(string); // We're in a browser. Newlines are mandated
  }
}

function do_reverse(loop$remaining, loop$accumulator) {
  while (true) {
    let remaining = loop$remaining;
    let accumulator = loop$accumulator;
    if (remaining.hasLength(0)) {
      return accumulator;
    } else {
      let item = remaining.head;
      let rest$1 = remaining.tail;
      loop$remaining = rest$1;
      loop$accumulator = prepend(item, accumulator);
    }
  }
}

function reverse(xs) {
  return do_reverse(xs, toList([]));
}

class Get extends CustomType {}

class Https extends CustomType {}

class Request extends CustomType {
  constructor(method, headers, body, scheme, host, port, path, query) {
    super();
    this.method = method;
    this.headers = headers;
    this.body = body;
    this.scheme = scheme;
    this.host = host;
    this.port = port;
    this.path = path;
    this.query = query;
  }
}

// A wrapper around a promise to prevent `Promise<Promise<T>>` collapsing into
// `Promise<T>`.
class PromiseLayer {
  constructor(promise) {
    this.promise = promise;
  }

  static wrap(value) {
    return value instanceof Promise ? new PromiseLayer(value) : value;
  }

  static unwrap(value) {
    return value instanceof PromiseLayer ? value.promise : value;
  }
}

function resolve(value) {
  return Promise.resolve(PromiseLayer.wrap(value));
}

function then_await(promise, fn) {
  return promise.then((value) => fn(PromiseLayer.unwrap(value)));
}

class Bytes extends CustomType {
  constructor(x0) {
    super();
    this[0] = x0;
  }
}

class Text extends CustomType {
  constructor(x0) {
    super();
    this[0] = x0;
  }
}

function from_string(string) {
  return new Text(from_string$1(string));
}

function to_list(loop$stack, loop$acc) {
  while (true) {
    let stack = loop$stack;
    let acc = loop$acc;
    if (stack.hasLength(0)) {
      return acc;
    } else if (stack.atLeastLength(1) && stack.head.hasLength(0)) {
      let remaining_stack = stack.tail;
      loop$stack = remaining_stack;
      loop$acc = acc;
    } else if (stack.atLeastLength(1) &&
    stack.head.atLeastLength(1) &&
    stack.head.head instanceof Bytes) {
      let bits = stack.head.head[0];
      let rest = stack.head.tail;
      let remaining_stack = stack.tail;
      loop$stack = prepend(rest, remaining_stack);
      loop$acc = prepend(bits, acc);
    } else if (stack.atLeastLength(1) &&
    stack.head.atLeastLength(1) &&
    stack.head.head instanceof Text) {
      let builder = stack.head.head[0];
      let rest = stack.head.tail;
      let remaining_stack = stack.tail;
      let bits = bit_array_from_string(to_string$2(builder));
      loop$stack = prepend(rest, remaining_stack);
      loop$acc = prepend(bits, acc);
    } else {
      let builders = stack.head.head[0];
      let rest = stack.head.tail;
      let remaining_stack = stack.tail;
      loop$stack = prepend(builders, prepend(rest, remaining_stack));
      loop$acc = acc;
    }
  }
}

function to_bit_array(builder) {
  let _pipe = toList([toList([builder])]);
  let _pipe$1 = to_list(_pipe, toList([]));
  let _pipe$2 = reverse(_pipe$1);
  return bit_array_concat(_pipe$2);
}

function print(string) {
  return print$1(string);
}

function println(string) {
  return console_log(string);
}

function main() {
  let req = new Request(
    new Get(),
    toList([]),
    to_bit_array(from_string("")),
    new Https(),
    "localhost",
    new None(),
    "/",
    new None(),
  );
  print("Simulating request to path: ");
  println(req.path);
  return then_await(
    serve(req),
    (result_response) => {
      if (result_response.isOk()) {
        let response = result_response[0];
        println("Got results:");
        print("\tstatus: ");
        println(to_string$3(response.status));
        print("\tbody: ");
        println(
          unwrap(to_string$1(response.body), "No body"),
        );
      } else {
        println("Error:");
      }
      return resolve(new Ok(undefined));
    },
  );
}

export { main };
