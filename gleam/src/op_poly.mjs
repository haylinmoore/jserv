import * as $gleam from './gleam.mjs';
import * as $http from '../gleam_http/gleam/http.mjs';
import * as $request from '../gleam_http/gleam/http/request.mjs';
import * as $option from '../gleam_stdlib/gleam/option.mjs';

export function get_request() {
    const req = Deno.core.ops.op_get_request();

    const method = $http.parse_method(req.method)[0];
    const headers = $gleam.toList(Object.entries(req.headers));
    const body = req;
    const scheme = new $http.Http();
    const host = req.host;
    const port = new $option.Some(80);
    const path = req.path;
    const query = new $option.None();

    return new $request.Request(
        method,
        headers,
        body,
        scheme,
        host,
        port,
        path,
        query
    );
}

export function put_response(response) {
    const res = {
        status: response.status,
        headers: Object.fromEntries(
            response.headers.toArray()
        ),
    };

    Deno.core.ops.op_put_body(response.body.buffer);
    Deno.core.ops.op_put_response(res);
}