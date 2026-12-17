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

-module(statser_listener).

-include_lib("kernel/include/logger.hrl").

-behaviour(gen_server).

%% API
-export([start_link/1]).

%% gen_server callbacks
-export([
    init/1,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    terminate/2,
    code_change/3
]).

-record(state, {socket, pattern, filters}).

%%%===================================================================
%%% API
%%%===================================================================

-spec start_link(gen_tcp:socket()) -> gen_server:start_ret().
start_link(Socket) ->
    gen_server:start_link(?MODULE, Socket, []).

%%%===================================================================
%%% gen_server callbacks
%%%===================================================================

init(Socket) ->
    ?LOG_DEBUG("starting new listener instance [~w]", [self()]),

    gen_server:cast(self(), {accept, Socket}),

    {ok, #state{socket = none}}.

handle_call(_Request, _From, State) ->
    Reply = ok,
    {reply, Reply, State}.

handle_cast({accept, Socket}, State) ->
    % accept connection
    {ok, LSocket} = gen_tcp:accept(Socket),

    listen(LSocket),

    Pattern = binary:compile_pattern([<<" ">>, <<"\t">>]),
    Filters = statser_config:get_metric_filters(),

    % trigger new listener
    statser_listeners_parent:start_listener(listeners),

    {noreply, State#state{socket = LSocket, pattern = Pattern, filters = Filters}};
handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info({tcp, _Sock, Data}, State) ->
    case process_line(State, Data) of
        {skip, _, _} ->
            statser_instrumentation:increment(<<"metrics-blacklisted">>);
        {Path, {ok, Value}, {ok, TimeStamp}} ->
            statser_router:line(Path, Value, TimeStamp),

            statser_instrumentation:increment(<<"metrics-received">>),
            ?LOG_DEBUG("received ~p: ~w at ~w", [Path, Value, TimeStamp]);
        _Error ->
            statser_instrumentation:increment(<<"invalid-metrics">>),
            ?LOG_WARNING("invalid metric received: ~p", [Data])
    end,

    listen(State#state.socket),
    {noreply, State};
handle_info({tcp_closed, Sock}, State) ->
    ?LOG_DEBUG("socket ~w closed [~w]", [Sock, self()]),
    {stop, normal, State};
handle_info(Info, State) ->
    ?LOG_WARNING("expected message in protobuf listener: ~p", [Info]),
    {noreply, State}.

terminate(_Reason, State) ->
    case State#state.socket of
        none ->
            statser_listeners_parent:start_listener(listeners);
        Socket ->
            gen_tcp:close(Socket)
    end,
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%%%===================================================================
%%% Internal functions
%%%===================================================================

listen(Socket) ->
    inet:setopts(Socket, [{active, once}]).

process_line(#state{pattern = Pattern, filters = Filters}, Data) ->
    case binary:split(Data, Pattern, [global, trim_all]) of
        % usual graphite format: 'path value timestamp'
        [Path, ValueBS, TimeStampBS] ->
            Value = statser_util:to_number(ValueBS),
            TimeStamp = to_epoch(TimeStampBS),
            {filter_path(Path, Filters), Value, TimeStamp};
        % graphite format w/o timestamp: 'path value'
        [Path, ValueBS] ->
            Value = statser_util:to_number(ValueBS),
            TimeStamp = statser_util:seconds(),
            {filter_path(Path, Filters), Value, {ok, TimeStamp}};
        _Otherwise ->
            error
    end.

filter_path(Path, Filters) ->
    case statser_config:metric_passes_filters(Path, Filters) of
        true -> Path;
        false -> skip
    end.

to_epoch(Binary) ->
    List = binary_to_list(Binary),
    case string:to_integer(List) of
        {error, _} -> error;
        {Result, _Rest} -> {ok, Result}
    end.
