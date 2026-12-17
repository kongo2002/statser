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

-module(statser_listener_proto).

-behaviour(gen_server).

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").
-endif.

-include_lib("kernel/include/logger.hrl").
-include("carbon.hrl").
-include("statser.hrl").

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

-record(state, {socket, filters}).

-define(LENGTH_SIZE, 4).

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
    ?LOG_DEBUG("starting new protobuf listener instance [~w]", [self()]),

    gen_server:cast(self(), {accept, Socket}),

    {ok, #state{socket = none}}.

handle_call(_Request, _From, State) ->
    Reply = ok,
    {reply, Reply, State}.

handle_cast({accept, Socket}, State) ->
    % accept connection
    {ok, LSocket} = gen_tcp:accept(Socket),

    Filters = statser_config:get_metric_filters(),

    % trigger new listener
    statser_listeners_parent:start_listener(protobuf_listeners),

    self() ! read,

    {noreply, State#state{socket = LSocket, filters = Filters}};
handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(read, #state{socket = Socket} = State) ->
    case read_length(Socket) of
        {ok, Length} ->
            {ok, Data} = gen_tcp:recv(Socket, Length),

            Payload = carbon:decode_msg(Data, 'Payload'),
            ?LOG_DEBUG("read protobuf data: ~p", [Payload]),

            Metrics = protobuf_to_metrics(Payload, State#state.filters),

            lists:foreach(
                fun({M, V, TS}) ->
                    statser_router:line(M, V, TS),
                    statser_instrumentation:increment(<<"protobuf.handled-values">>)
                end,
                Metrics
            ),

            self() ! read,
            {noreply, State};
        error ->
            {stop, normal, State}
    end;
handle_info({tcp_closed, Sock}, State) ->
    ?LOG_INFO("socket ~w closed [~w]", [Sock, self()]),
    {stop, normal, State};
handle_info(Info, State) ->
    ?LOG_WARNING("expected message in protobuf listener: ~p", [Info]),
    {noreply, State}.

terminate(_Reason, State) ->
    case State#state.socket of
        none ->
            statser_listeners_parent:start_listener(protobuf_listeners);
        Socket ->
            gen_tcp:close(Socket)
    end,
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%%%===================================================================
%%% Internal functions
%%%===================================================================

read_length(Socket) ->
    case gen_tcp:recv(Socket, ?LENGTH_SIZE) of
        {ok, <<Length:32/unsigned-integer-big>> = Data} ->
            ?LOG_DEBUG("read length: ~p (~p)", [Length, Data]),
            {ok, Length};
        {error, closed} ->
            error;
        Unexpected ->
            ?LOG_ERROR("unexpected error in protobuf listener: ~p", [Unexpected]),
            error
    end.

extract_metric_values(Metric, Points) ->
    lists:map(
        fun(#'Point'{value = V, timestamp = TS}) ->
            {Metric, V, TS}
        end,
        Points
    ).

protobuf_to_metrics(#'Payload'{metrics = Metrics}, Filters) ->
    lists:flatmap(
        fun(#'Metric'{metric = Metric, points = Ps}) ->
            case statser_config:metric_passes_filters(Metric, Filters) of
                true ->
                    extract_metric_values(Metric, Ps);
                false ->
                    statser_instrumentation:increment(<<"metrics-blacklisted">>),
                    []
            end
        end,
        Metrics
    ).

%%
%% TESTS
%%

-ifdef(TEST).

metric_to_payload(Metric, Points) ->
    MS = [#'Metric'{metric = Metric, points = Points}],
    #'Payload'{metrics = MS}.

pt(Value, TS) ->
    #'Point'{value = Value, timestamp = TS}.

mk_pattern(Expr) ->
    {ok, Pattern} = re:compile(Expr, [no_auto_capture]),
    #metric_pattern{name = Expr, pattern = Pattern}.

protobuf_to_metrics_test_() ->
    MS1 = metric_to_payload(<<"foo.bar">>, []),
    MS2 = metric_to_payload(<<"foo.bar">>, [pt(100, 10), pt(200, 20), pt(300, 30)]),
    MS3 = metric_to_payload(<<"ham.eggs">>, [pt(100, 10), pt(200, 20), pt(300, 30)]),

    Filters = #metric_filters{blacklist = [mk_pattern("^foo")]},

    [
        ?_assertEqual([], protobuf_to_metrics(MS1, none)),
        ?_assertEqual(
            [
                {<<"foo.bar">>, 100, 10},
                {<<"foo.bar">>, 200, 20},
                {<<"foo.bar">>, 300, 30}
            ],
            protobuf_to_metrics(MS2, none)
        ),
        ?_assertEqual([], protobuf_to_metrics(MS2, Filters)),
        ?_assertEqual(3, length(protobuf_to_metrics(MS3, Filters)))
    ].

protobuf_to_metrics_utf8_test() ->
    Name = <<"temp.caf\x{e9}.\x{6e29}"/utf8>>,
    Wire = carbon:encode_msg(metric_to_payload(Name, [pt(100, 10)])),
    Payload = carbon:decode_msg(Wire, 'Payload'),
    ?assertEqual([{Name, 100.0, 10}], protobuf_to_metrics(Payload, none)).

-endif.
