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

-module(statser_health).

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").
-endif.

-behaviour(gen_server).

-include_lib("kernel/include/logger.hrl").
-include("statser.hrl").

%% API
-export([
    start_link/0,
    alive/1,
    metrics/0,
    subscribe/1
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

-define(DEFAULT_HEALTH_TIMER_INTERVAL, 30000).
-define(HEALTH_UPDATE_INTERVAL_SECS, 10).

-record(state, {subscribers = [], timer, interval, metrics, services}).

%%%===================================================================
%%% API
%%%===================================================================

-spec start_link() -> gen_server:start_ret().
start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec subscribe(pid()) -> ok.
subscribe(Ref) ->
    gen_server:cast(?MODULE, {subscribe, Ref}).

-spec metrics() -> iodata().
metrics() ->
    gen_server:call(?MODULE, metrics).

-spec alive(atom() | binary()) -> ok.
alive(Name) ->
    % schedule next health heartbeat
    erlang:send_after(?DEFAULT_HEALTH_TIMER_INTERVAL, self(), health),

    % and send an alive report immediately
    Now = statser_util:seconds(),
    gen_server:cast(?MODULE, {alive, Name, Now}),
    ok.

%%%===================================================================
%%% gen_server callbacks
%%%===================================================================

init([]) ->
    Interval = ?HEALTH_UPDATE_INTERVAL_SECS,
    ?LOG_INFO("starting health service with update interval of ~w sec", [Interval]),

    State = #state{
        subscribers = [],
        metrics = maps:new(),
        services = maps:new(),
        interval = Interval * ?MILLIS_PER_SEC
    },

    {ok, schedule_refresh(State)}.

handle_call(metrics, _From, State) ->
    Json = prepare_metrics(State),
    {reply, Json, State};
handle_call(_Request, _From, State) ->
    {reply, ok, State}.

handle_cast({subscribe, Ref}, State) ->
    Subs = State#state.subscribers,
    notify([Ref], State#state.interval, State#state.metrics, State#state.services),
    {noreply, State#state{subscribers = [Ref | Subs]}};
handle_cast({alive, Name, Time}, #state{services = Srv} = State) ->
    Services = maps:put(Name, Time, Srv),
    {noreply, State#state{services = Services}};
handle_cast({metrics, Metrics}, State) ->
    {noreply, State#state{metrics = Metrics}};
handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(refresh, State) ->
    Subscribers = State#state.subscribers,
    Interval = State#state.interval,
    Metrics = State#state.metrics,
    Services = State#state.services,

    Subs = notify(Subscribers, Interval, Metrics, Services),
    State0 = State#state{subscribers = Subs},

    {noreply, schedule_refresh(State0)};
handle_info(Info, State) ->
    ?LOG_WARNING("health: unhandled message ~p", [Info]),
    {noreply, State}.

terminate(_Reason, #state{timer = Timer}) ->
    ?LOG_INFO("terminating health service at ~w", [self()]),
    erlang:cancel_timer(Timer, [{async, true}]),
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%%%===================================================================
%%% Internal functions
%%%===================================================================

schedule_refresh(#state{interval = Interval} = State) ->
    Timer = erlang:send_after(Interval, self(), refresh),
    State#state{timer = Timer}.

prepare_metrics(#state{interval = Interval, metrics = Metrics, services = Services}) ->
    prepare_metrics(Interval, Metrics, Services).

prepare_metrics(Interval, Metrics, Services) ->
    Now = statser_util:seconds(),
    Stats = lists:map(
        fun
            ({K, V}) when is_number(V) ->
                PerSecond = V / Interval * ?MILLIS_PER_SEC,
                #{name => K, value => PerSecond, type => counter};
            ({K, Vs}) when is_list(Vs) ->
                Avg = statser_calc:safe_average(Vs),
                #{name => K, value => Avg, type => average}
        end,
        maps:to_list(Metrics)
    ),

    SrvHealth = lists:map(
        fun({K, V}) ->
            Good = (Now - V) < 120,
            #{name => K, timestamp => V, good => Good}
        end,
        maps:to_list(Services)
    ),

    Health = [
        #{name => <<"health">>, good => true, timestamp => Now},
        #{name => <<"server">>, good => true, timestamp => Now}
    ],

    json:encode(#{
        stats => Stats,
        timestamp => Now,
        interval => Interval,
        health => Health ++ SrvHealth
    }).

notify(Subs, Interval, Metrics, Services) ->
    Json = prepare_metrics(Interval, Metrics, Services),
    Chunk = iolist_to_binary(["data: ", Json, "\n\n"]),

    lists:flatmap(
        fun(Sub) ->
            case elli_request:send_chunk(Sub, Chunk) of
                ok -> [Sub];
                {error, closed} -> [];
                {error, timeout} -> []
            end
        end,
        Subs
    ).
