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

%%%-------------------------------------------------------------------
%% @doc statser metrics handler supervisor.
%% @end
%%%-------------------------------------------------------------------

-module(statser_metrics_sup).

-include("statser.hrl").

-behaviour(supervisor).

%% API
-export([
    start_link/0,
    start_handler/1,
    start_handler/2
]).

%% Supervisor callbacks
-export([init/1]).

%%%===================================================================
%%% API functions
%%%===================================================================

-spec start_link() -> supervisor:startlink_ret().
start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec start_handler(binary()) -> supervisor:startchild_ret().
start_handler(Path) ->
    supervisor:start_child(?MODULE, [Path]).

-spec start_handler(binary(), whisper_metadata() | none) -> supervisor:startchild_ret().
start_handler(Path, Config) ->
    supervisor:start_child(?MODULE, [Path, Config]).

%%%===================================================================
%%% Supervisor callbacks
%%%===================================================================

init([]) ->
    SupFlags = #{strategy => simple_one_for_one, intensity => 60, period => 3600},
    Handler = #{
        id => handler,
        start => {statser_metric_handler, start_link, []},
        restart => temporary,
        shutdown => 1000
    },
    {ok, {SupFlags, [Handler]}}.

%%%===================================================================
%%% Internal functions
%%%===================================================================
