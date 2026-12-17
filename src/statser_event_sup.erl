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

-module(statser_event_sup).

-behaviour(gen_server).

%% API
-export([
    start_link/3,
    start_link/4,
    stop/1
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

%%%===================================================================
%%% API
%%%===================================================================

% instead of 'gen_event:add_sup_handler()' use 'statser_event_sup:start_link()'
%
% named processes shall use:
%   'statser_event_sup:start_link({local, name}, ...)'

-spec start_link(gen_server:server_ref(), gen_event:handler(), gen_event:handler_args()) -> gen_server:start_ret().
start_link(Manager, Handler, Args) ->
    gen_server:start_link(statser_event_sup, {Manager, Handler, Args}, []).

-spec start_link(gen_server:server_name(), gen_server:server_ref(), gen_event:handler(), gen_event:handler_args()) ->
    gen_server:start_ret().
start_link(ServerName, Manager, Handler, Args) ->
    gen_server:start_link(ServerName, statser_event_sup, {Manager, Handler, Args}, []).

stop(Pid) ->
    gen_server:call(Pid, stop).

%%%===================================================================
%%% gen_server callbacks
%%%===================================================================

init({Manager, Handler, Args}) ->
    case gen_event:add_sup_handler(Manager, Handler, Args) of
        ok ->
            {ok, {Manager, Handler}};
        {stop, Error} ->
            {stop, Error}
    end.

handle_call(stop, _From, State) ->
    {stop, normal, ok, State};
handle_call(_Request, _From, State) ->
    {reply, ok, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info({gen_event_EXIT, _Handler, Reason}, State) ->
    {stop, Reason, State};
handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, _State) ->
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.
