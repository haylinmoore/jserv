import gleam/bit_array
import gleam/fetch.{type FetchError}
import gleam/http/request.{type Request}
import gleam/http/response.{type Response}
import gleam/javascript/promise
import gleam/string

pub fn serve(
  request: Request(BitArray),
) -> promise.Promise(Result(Response(BitArray), FetchError)) {
  let path = string.concat(["https://example.com", request.path])
  let assert Ok(req) = request.to(path)

  // Send the HTTP request to the server
  use resp <- promise.try_await(fetch.send(req))
  use resp <- promise.try_await(fetch.read_text_body(resp))

  let body = bit_array.from_string(resp.body)

  promise.resolve(Ok(
    response.new(resp.status)
    |> response.prepend_header("made-with", "Gleam")
    |> response.set_body(body),
  ))
}
