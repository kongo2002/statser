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

-module(statser_instrumentation).

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").
-endif.

-behaviour(gen_server).

-include_lib("kernel/include/logger.hrl").
-include("statser.hrl").

%% API
-export([
    start_link/0,
    increment/1,
    increment/2,
    record/2
]).

%% gen_server callbacks
-export([
    init/1,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    terminate/2,
    code_change/3
]).

-record(state, {metrics, path, interval, timer}).

-define(DEFAULT_INSTRUMENTATION_INTERVAL_SECS, 10).

%%%===================================================================
%%% API
%%%===================================================================

-spec start_link() -> gen_server:start_ret().
start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec increment(binary()) -> ok.
increment(Key) -> increment(Key, 1).

-spec increment(binary(), number()) -> ok.
increment(Key, Amount) ->
    gen_server:cast(?MODULE, {increment, Key, Amount}).

-spec record(binary(), number()) -> ok.
record(Key, Value) ->
    gen_server:cast(?MODULE, {record, Key, Value}).

%%%===================================================================
%%% gen_server callbacks
%%%===================================================================

init([]) ->
    ?LOG_INFO("starting instrumentation service at ~p", [self()]),
    gen_server:cast(self(), prepare),
    statser_health:alive(instrumentation),

    {ok, #state{metrics = maps:new()}}.

handle_call(_Request, _From, State) ->
    Reply = ok,
    {reply, Reply, State}.

handle_cast(prepare, State) ->
    Hostname = get_hostname(),
    Path = <<"statser.instrumentation.", Hostname/binary, ".">>,

    % TODO: determine interval from configuration
    % or rather ensure/check if the metrics archive retention matches correctly
    Interval = ?DEFAULT_INSTRUMENTATION_INTERVAL_SECS * ?MILLIS_PER_SEC,
    State0 = State#state{interval = Interval, path = Path},

    ?LOG_INFO("preparing instrumentation service timer with interval of ~w ms", [Interval]),

    {noreply, schedule_update_metrics(State0)};
handle_cast({increment, Key, Amount}, State) ->
    Map = increment_metrics(Key, Amount, State#state.metrics),
    {noreply, State#state{metrics = Map}};
handle_cast({record, Key, Value}, State) ->
    Map = record_metrics(Key, Value, State#state.metrics),
    {noreply, State#state{metrics = Map}};
handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(update_metrics, State) ->
    Now = statser_util:seconds(),
    Path = State#state.path,
    Metrics = State#state.metrics,
    ?LOG_DEBUG("instrumentation: handle metrics update - current ~p", [Metrics]),

    gen_server:cast(statser_health, {metrics, Metrics}),

    UpdatedM = maps:fold(
        fun
            (K, V, Map) when is_number(V) ->
                Rate = V / (State#state.interval / ?MILLIS_PER_SEC),
                publish(<<K/binary, ".rate">>, Rate, Now, Path),
                publish(<<K/binary, ".count">>, V, Now, Path),
                maps:put(K, 0, Map);
            (K, Vs, Map) when is_list(Vs) ->
                Avg = statser_calc:safe_average(Vs),
                publish(K, Avg, Now, Path),
                maps:put(K, [], Map);
            (_K, _V, Map) ->
                Map
        end,
        Metrics,
        Metrics
    ),

    State0 = schedule_update_metrics(State),
    {noreply, State0#state{metrics = UpdatedM}};
handle_info(health, State) ->
    statser_health:alive(instrumentation),
    {noreply, State};
handle_info(Info, State) ->
    ?LOG_WARNING("instrumentation: unhandled message ~p", [Info]),
    {noreply, State}.

terminate(_Reason, #state{timer = Timer}) ->
    ?LOG_INFO("terminating instrumentation service at ~w", [self()]),
    erlang:cancel_timer(Timer, [{async, true}]),
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%%%===================================================================
%%% Internal functions
%%%===================================================================

schedule_update_metrics(#state{interval = Interval} = State) ->
    Timer = erlang:send_after(Interval, self(), update_metrics),
    State#state{timer = Timer}.

publish(Key, Value, TS, Path) ->
    Metric = <<Path/binary, Key/binary>>,
    statser_router:line(Metric, Value, TS).

increment_metrics(Key, Amount, Map) when is_number(Amount) ->
    Update = fun
        (Value) when is_number(Value) -> Value + Amount;
        (Value) -> Value
    end,
    maps:update_with(Key, Update, Amount, Map);
increment_metrics(_Key, _Amount, Map) ->
    Map.

record_metrics(Key, Value, Map) when is_number(Value) ->
    Update = fun
        (Values) when is_list(Values) -> [Value | Values];
        (Values) -> Values
    end,
    maps:update_with(Key, Update, [Value], Map);
record_metrics(_Key, _Value, Map) ->
    Map.

get_hostname() ->
    {ok, Hostname} = inet:gethostname(),
    re:replace(Hostname, "[^a-zA-Z0-9_]+", "_", [global, {return, binary}]).

%%%===================================================================
%%% Tests
%%%===================================================================

-ifdef(TEST).

increment_metrics_test_() ->
    [
        ?_assertEqual(#{"foo" => 1}, increment_metrics("foo", 1, #{})),
        ?_assertEqual(#{"foo" => 36}, increment_metrics("foo", 2, #{"foo" => 34})),
        ?_assertEqual(#{"foo" => 20, "bar" => 25}, increment_metrics("foo", 10, #{"bar" => 25, "foo" => 10})),
        ?_assertEqual(#{"bar" => 25}, increment_metrics("foo", none, #{"bar" => 25}))
    ].

record_metrics_test_() ->
    [
        ?_assertEqual(#{"foo" => [1]}, record_metrics("foo", 1, #{})),
        ?_assertEqual(#{"foo" => [2, 1]}, record_metrics("foo", 2, #{"foo" => [1]})),
        ?_assertEqual(#{"foo" => [8, 1], "bar" => 34}, record_metrics("foo", 8, #{"foo" => [1], "bar" => 34})),
        ?_assertEqual(#{"foo" => 9}, record_metrics("foo", 9, #{"foo" => 9}))
    ].

% TEST
-endif.
