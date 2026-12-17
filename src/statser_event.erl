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

-module(statser_event).

-behaviour(gen_event).

-export([
    start_link/0,
    start_link/1,
    notify/1,
    stop/1
]).

%% gen_event callbacks
-export([
    init/1,
    handle_event/2,
    handle_call/2,
    handle_info/2,
    terminate/2,
    code_change/3
]).

-spec start_link() -> {ok, pid()} | {error, term()}.
start_link() ->
    gen_event:start_link({local, ?MODULE}).

-spec start_link(fun((term()) -> term())) -> gen_server:start_ret().
start_link(Fun) ->
    Handler = {statser_event, make_ref()},
    statser_event_sup:start_link(statser_event, Handler, Fun).

-spec notify(term()) -> ok.
notify(Event) ->
    gen_event:notify(?MODULE, Event).

stop(Pid) ->
    statser_event_sup:stop(Pid).

%%%===================================================================
%%% gen_event callbacks
%%%===================================================================

init(Func) ->
    {ok, Func}.

handle_event(Event, Fun) when is_function(Fun, 1) ->
    Fun(Event),
    {ok, Fun};
handle_event(Event, {Fun, Acc}) when is_function(Fun, 2) ->
    Acc0 = Fun(Event, Acc),
    {ok, {Fun, Acc0}};
handle_event(_Event, State) ->
    {ok, State}.

handle_call(_Request, State) ->
    Reply = ok,
    {ok, Reply, State}.

handle_info(_Info, State) ->
    {ok, State}.

terminate(_Reason, _State) ->
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%%%===================================================================
%%% Internal functions
%%%===================================================================
