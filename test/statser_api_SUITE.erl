-module(statser_api_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-export([all/0, init_per_suite/1, end_per_suite/1]).

-export([
    metrics_query_non_existing_target/1,
    render_non_existing_target/1,
    render_functions_of_non_existing_target/1,
    render_sent_metric/1
]).

-define(API, "http://localhost:8080").
-define(CARBON_PORT, 2003).

all() ->
    [
        metrics_query_non_existing_target,
        render_non_existing_target,
        render_functions_of_non_existing_target,
        render_sent_metric
    ].

init_per_suite(Config) ->
    ok = application:set_env(statser, data_dir, list_to_binary(?config(priv_dir, Config))),
    {ok, _} = application:ensure_all_started(inets),
    {ok, _} = application:ensure_all_started(statser),
    Config.

end_per_suite(_Config) ->
    ok = application:stop(statser),
    ok.

metrics_query_non_existing_target(_Config) ->
    ?assertEqual([], metrics_request("does.not.exist")),
    ?assertEqual([], metrics_request("does.not.*")).

render_non_existing_target(_Config) ->
    ?assertEqual([], render_request(["does.not.exist"])),
    ?assertEqual([], render_request(["does.not.exist", "doesnt.exist.either"])),
    ?assertEqual([], render_request(["does.not.*"])).

render_functions_of_non_existing_target(_Config) ->
    ?assertEqual([], render_request(["perSecond(does.not.exist)"])),
    ?assertEqual([], render_request(["sumSeries(does.not.*)"])).

render_sent_metric(_Config) ->
    send_metric("foo.bar", 100),
    HasValue = fun() ->
        case render_request(["foo.bar"]) of
            [#{<<"datapoints">> := Points}] -> lists:any(fun([V, _TS]) -> V == 100 end, Points);
            _ -> false
        end
    end,
    ?assert(wait_until(HasValue, 20)).

wait_until(Fun, 0) ->
    Fun();
wait_until(Fun, Retries) ->
    case Fun() of
        true ->
            true;
        false ->
            timer:sleep(50),
            wait_until(Fun, Retries - 1)
    end.

send_metric(Metric, Value) ->
    Line = io_lib:format("~s ~w ~w~n", [Metric, Value, erlang:system_time(second)]),
    {ok, Sock} = gen_tcp:connect("127.0.0.1", ?CARBON_PORT, [binary]),
    ok = gen_tcp:send(Sock, Line),
    ok = gen_tcp:close(Sock).

metrics_request(Query) ->
    {ok, {{_, 200, _}, _, Body}} = httpc:request(?API ++ "/metrics?query=" ++ Query),
    json:decode(list_to_binary(Body)).

render_request(Targets) ->
    Params = lists:join("&", ["target=" ++ T || T <- Targets] ++ ["from=-15min"]),
    Request = {?API ++ "/render", [], "application/x-www-form-urlencoded", lists:flatten(Params)},
    {ok, {{_, 200, _}, _, Body}} = httpc:request(post, Request, [], []),
    json:decode(list_to_binary(Body)).
