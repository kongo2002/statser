% Copyright 2017-2018 Gregor Uhlenheuer
%
% Licensed under the Apache License, Version 2.0 (the "License");
% you may not use this file except in compliance with the License.
% You may obtain a copy of the License at
%
%     http://www.apache.org/licenses/LICENSE-2.0
%
% Unless required by applicable law or agreed to in writing, software
% distributed under the License is distributed on an "AS IS" BASIS,
% WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
% See the License for the specific language governing permissions and
% limitations under the License.

-module(statser_dashboard).

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").
-endif.

-include("api.hrl").
-include("statser.hrl").

-export([handle/3]).

-define(DOCROOT, <<"assets">>).

% root request
-spec handle(elli:http_method(), [binary()], elli:req()) -> elli_handler:result().
handle('GET', [], _Req) ->
    {301, [{<<"Location">>, <<"/.statser/index.html">>}], []};
% request metrics snapshot - 'pull-style' API
handle('GET', [<<"metrics">>], _Req) ->
    Metrics = statser_health:metrics(),
    {200, ?DEFAULT_HEADERS_CORS, Metrics};
% open SSE stream
handle('GET', [<<"stream">>], Req) ->
    statser_health:subscribe(elli_request:chunk_ref(Req)),

    {chunk, [{<<"Content-Type">>, <<"text/event-stream">>}]};
% arbitrary file request
handle('GET', Path, _Req) ->
    Filepath = filename:join([?DOCROOT | Path]),
    valid_path(Filepath) orelse throw({403, [], <<"Permission denied">>}),

    case file:read_file(Filepath) of
        {ok, Bin} ->
            {ok, [{<<"Content-Type">>, content_type(Filepath)}], Bin};
        {error, enoent} ->
            {404, <<"not found">>}
    end;
handle(_, _, _Req) ->
    {404, [], <<"not found">>}.

%%%===================================================================
%%% Internal functions
%%%===================================================================

% browsers refuse module scripts and standards-mode stylesheets without a matching type
content_type(Path) ->
    case filename:extension(Path) of
        <<".html">> -> <<"text/html; charset=utf-8">>;
        <<".js">> -> <<"text/javascript; charset=utf-8">>;
        <<".css">> -> <<"text/css; charset=utf-8">>;
        _ -> <<"application/octet-stream">>
    end.

valid_path(Path) ->
    case binary:match(Path, <<"..">>) of
        {_, _} -> false;
        nomatch -> true
    end.
