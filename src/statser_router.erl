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

-module(statser_router).

-include_lib("kernel/include/logger.hrl").
-include("statser.hrl").

-behaviour(gen_server).

%% API
-export([start_link/0]).

-export([
    line/2,
    line/3,
    ping_handler/1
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

-record(state, {}).

%%%===================================================================
%%% API
%%%===================================================================

-spec start_link() -> gen_server:start_ret().
start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec line(binary(), number()) -> ok.
line(Metric, Value) ->
    line(Metric, Value, statser_util:seconds()).

-spec line(binary(), number(), integer()) -> ok.
line(Metric, Value, Timestamp) ->
    gen_server:cast(?MODULE, {line, Metric, Value, Timestamp}).

-spec ping_handler(binary()) -> ok.
ping_handler(Path) ->
    case ets:lookup(metrics, Path) of
        [] ->
            statser_metrics_sup:start_handler(Path),
            ok;
        _Existing ->
            % metrics handler already exists -> nothing to be done here
            ok
    end.

%%%===================================================================
%%% gen_server callbacks
%%%===================================================================

init([]) ->
    ?LOG_DEBUG("starting router instance at ~p", [self()]),
    statser_health:alive(router),

    {ok, #state{}}.

handle_call(_Request, _From, State) ->
    Reply = ok,
    {reply, Reply, State}.

handle_cast({line, _Path, _Val, _TS} = Line, State) ->
    dispatch(Line),
    {noreply, State};
handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(health, State) ->
    statser_health:alive(router),
    {noreply, State};
handle_info(Info, State) ->
    ?LOG_WARNING("router: unhandled message ~p", [Info]),
    {noreply, State}.

terminate(_Reason, _State) ->
    ?LOG_INFO("terminating statser_router"),
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%%%===================================================================
%%% Internal functions
%%%===================================================================

-spec dispatch({line, binary(), number(), integer()}) -> ok.
dispatch({line, Path, _, _} = Line) ->
    Target =
        case ets:lookup(metrics, Path) of
            [] ->
                case statser_metrics_sup:start_handler(Path) of
                    {ok, Pid} ->
                        Pid;
                    {error, Reason} ->
                        ?LOG_ERROR("failed to start metric handler: ~p", [Reason]),
                        [{Path, Pid}] = ets:lookup(metrics, Path),
                        Pid
                end;
            [{Path, Pid}] ->
                Pid
        end,
    gen_server:cast(Target, Line).
