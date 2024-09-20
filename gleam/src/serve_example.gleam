import gleam/bit_array
import gleam/fetch.{type FetchError}
import gleam/http/request.{type Request}
import gleam/http/response.{type Response}
import gleam/javascript/promise
import gleam/string

pub fn serve(
  request: Request(BitArray),
) -> promise.Promise(Result(Response(BitArray), FetchError)) {
  let body = bit_array.from_string(string.concat(["Hello from ", request.path]))

  promise.resolve(Ok(
    response.new(200)
    |> response.prepend_header("made-with", "Gleam")
    |> response.set_body(body),
  ))
}
