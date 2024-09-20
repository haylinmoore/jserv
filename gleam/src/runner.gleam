import gleam/bit_array
import gleam/fetch.{type FetchError}
import gleam/http/request.{type Request}
import gleam/http/response.{type Response}
import gleam/javascript/promise

@external(javascript, "ttoef:/user.js", "serve")
fn serve(
  req: Request(BitArray),
) -> promise.Promise(Result(Response(BitArray), FetchError))

@external(javascript, "./op_poly.mjs", "get_request")
fn get_request() -> Request(BitArray)

@external(javascript, "./op_poly.mjs", "put_response")
fn put_response(response: Response(BitArray)) -> Nil

pub fn main() {
  let req = get_request()

  // Await the promise and pattern match on the result
  use result_response <- promise.await(serve(req))

  // Print the result
  case result_response {
    Ok(response) -> {
      put_response(response)
    }
    Error(_) -> {
      put_response(response.Response(
        status: 500,
        headers: [],
        body: bit_array.from_string("Error in gleam"),
      ))
    }
  }

  promise.resolve(Ok(Nil))
}
