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

-module(statser_dispatcher).

-behaviour(gen_server).

-include_lib("kernel/include/logger.hrl").
-include("statser.hrl").

%% API
-export([
    start_link/0,
    fetch/4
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

-define(TIMEOUT, 1800).

-record(state, {}).

%%%===================================================================
%%% API
%%%===================================================================

-spec start_link() -> gen_server:start_ret().
start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec fetch(binary(), integer(), integer(), integer()) -> [series()].
fetch(Path, From, Until, Now) ->
    Result =
        case ets:lookup(metrics, Path) of
            [] ->
                % there is nothing cached to be merged
                % -> just read from fs directly
                File = statser_metric_handler:get_whisper_file(Path),
                statser_whisper:fetch(File, From, Until, Now);
            [{_Path, Pid}] ->
                gen_server:call(Pid, {fetch, From, Until, Now}, ?TIMEOUT)
        end,
    case Result of
        #series{} -> [Result#series{target = Path}];
        _Error -> []
    end.

%%%===================================================================
%%% gen_server callbacks
%%%===================================================================

init([]) ->
    ?LOG_INFO("starting remote dispatcher at ~p", [self()]),
    {ok, #state{}}.

handle_call({fetch, Path, From, Until, Now}, _From, State) ->
    Reply = fetch(Path, From, Until, Now),
    {reply, Reply, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, _State) ->
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%%%===================================================================
%%% Internal functions
%%%===================================================================
