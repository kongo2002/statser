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

-module(statser_metrics_watcher).

-include_lib("kernel/include/logger.hrl").
-include("statser.hrl").

-behaviour(gen_server).

%% API
-export([start_link/0]).

%% gen_server callbacks
-export([
    init/1,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    terminate/2,
    code_change/3
]).

-record(state, {timer}).

-define(HEARTBEAT_INTERVAL_SECONDS, 60).

%%%===================================================================
%%% API
%%%===================================================================

-spec start_link() -> gen_server:start_ret().
start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

%%%===================================================================
%%% gen_server callbacks
%%%===================================================================

init([]) ->
    {ok, schedule_heartbeat_timer(#state{})}.

handle_call(_Request, _From, State) ->
    Reply = ok,
    {reply, Reply, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(heartbeat, State) ->
    Handlers = ets:tab2list(metrics),

    ?LOG_DEBUG("checking ~p metric handlers' heartbeats", [length(Handlers)]),

    lists:foreach(
        fun({_Path, Pid}) ->
            gen_server:cast(Pid, check_heartbeat)
        end,
        Handlers
    ),

    {noreply, schedule_heartbeat_timer(State)};
handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, #state{timer = Timer}) ->
    ?LOG_INFO("terminating metrics watcher at ~w", [self()]),
    erlang:cancel_timer(Timer, [{async, true}]),
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%%%===================================================================
%%% Internal functions
%%%===================================================================

schedule_heartbeat_timer(State) ->
    Interval = ?HEARTBEAT_INTERVAL_SECONDS * ?MILLIS_PER_SEC,
    Timer = erlang:send_after(Interval, self(), heartbeat),
    State#state{timer = Timer}.
