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

-module(statser_listeners_parent).

-behaviour(gen_server).

-include_lib("kernel/include/logger.hrl").
-include("statser.hrl").

%% API
-export([
    start_link/1,
    start_listener/1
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

-record(state, {config, socket}).

-define(MAX_PREPARE_ATTEMPTS, 10).

%%%===================================================================
%%% API
%%%===================================================================

-spec start_link(listener_config()) -> gen_server:start_ret().
start_link(#listener_config{supervisor = Supervisor} = Config) ->
    gen_server:start_link({local, Supervisor}, ?MODULE, Config, []).

-spec start_listener(gen_server:server_ref()) -> ok.
start_listener(Supervisor) ->
    gen_server:cast(Supervisor, start).

%%%===================================================================
%%% gen_server callbacks
%%%===================================================================

init(Config) ->
    Type = Config#listener_config.child_name,
    ?LOG_DEBUG("initializing parent for listeners of type ~p", [Type]),

    self() ! {prepare, ?MAX_PREPARE_ATTEMPTS},

    {ok, #state{config = Config, socket = none}}.

handle_call(_Request, _From, State) ->
    Reply = ok,
    {reply, Reply, State}.

handle_cast(start, #state{config = Config} = State) ->
    Module = Config#listener_config.child_name,
    {ok, _Pid} = gen_server:start_link(Module, State#state.socket, []),

    {noreply, State};
handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info({prepare, Attempts}, State) when Attempts < 1 ->
    {stop, {error, listen_attempts_exceeded}, State};
handle_info({prepare, Attempts}, #state{config = Config} = State) ->
    SelfType = Config#listener_config.supervisor,
    Port = Config#listener_config.port,
    ChildName = Config#listener_config.child_name,

    % open listening socket
    ListenParams = [{active, false}, binary] ++ Config#listener_config.options,
    case gen_tcp:listen(Port, ListenParams) of
        {ok, Socket} ->
            ?LOG_INFO(
                "start listening for metrics on port ~w [type ~p]",
                [Port, ChildName]
            ),

            % start initial batch of listeners
            lists:foreach(
                fun(_) -> start_listener(SelfType) end,
                lists:seq(1, Config#listener_config.listeners)
            ),
            {noreply, State#state{socket = Socket}};
        % we only handle this error in here
        % because it's a common scenario in development scenarios
        % when quickly restarting the service
        {error, eaddrinuse} ->
            AttemptsLeft = Attempts - 1,
            ?LOG_WARNING("address already in use - ~w attempts left", [AttemptsLeft]),
            RescheduleInMillis = (?MAX_PREPARE_ATTEMPTS - AttemptsLeft) * ?MILLIS_PER_SEC,
            erlang:send_after(RescheduleInMillis, self(), {prepare, AttemptsLeft}),
            {noreply, State}
    end;
handle_info(Info, #state{config = Config} = State) ->
    Type = Config#listener_config.child_name,
    ?LOG_WARNING("unexpected message in listener parent for ~p: ~p", [Type, Info]),
    {noreply, State}.

terminate(_Reason, #state{socket = none}) ->
    ok;
terminate(_Reason, #state{socket = Socket}) ->
    gen_tcp:close(Socket),
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%%%===================================================================
%%% Internal functions
%%%===================================================================
