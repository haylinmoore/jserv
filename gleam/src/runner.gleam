import gleam/bit_array
import gleam/bytes_builder
import gleam/fetch.{type FetchError}
import gleam/http.{Get}
import gleam/http/request.{type Request}
import gleam/http/response.{type Response}
import gleam/int
import gleam/io
import gleam/javascript/promise
import gleam/option
import gleam/result

@external(javascript, "ttoef:/user.js", "serve")
fn serve(
  req: Request(BitArray),
) -> promise.Promise(Result(Response(BitArray), FetchError))

pub fn main() {
  let req =
    request.Request(
      Get,
      [],
      bytes_builder.to_bit_array(bytes_builder.from_string("")),
      http.Https,
      "localhost",
      option.None,
      "/",
      option.None,
    )

  io.print("Simulating request to path: ")
  io.println(req.path)

  // Await the promise and pattern match on the result
  use result_response <- promise.await(serve(req))

  // Print the result
  case result_response {
    Ok(response) -> {
      io.println("Got results:")
      io.print("\tstatus: ")
      io.println(int.to_string(response.status))
      io.print("\tbody: ")
      io.println(result.unwrap(bit_array.to_string(response.body), "No body"))
    }
    Error(_) -> {
      io.println("Error:")
    }
  }

  promise.resolve(Ok(Nil))
}
