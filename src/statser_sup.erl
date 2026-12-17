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
%% @doc statser top level supervisor.
%% @end
%%%-------------------------------------------------------------------

-module(statser_sup).

-behaviour(supervisor).

-include_lib("kernel/include/logger.hrl").
-include("statser.hrl").

%% API
-export([start_link/0]).

%% Supervisor callbacks
-export([init/1]).

%%%===================================================================
%%% API functions
%%%===================================================================

-spec start_link() -> supervisor:startlink_ret().
start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

%%%===================================================================
%%% Supervisor callbacks
%%%===================================================================

init([]) ->
    ?LOG_INFO("initial load of configuration"),
    ok = statser_config:load_config(),

    % owned by the top supervisor so the path -> handler registry
    % outlives crashes of any single worker
    ets:new(metrics, [set, named_table, public, {read_concurrency, true}]),

    ApiConfig = statser_config:get_api_config(),
    TcpConfig = statser_config:get_tcp_config(),
    UdpConfig = statser_config:get_udp_config(),
    ProtobufConfig = statser_config:get_protobuf_config(),

    Limits = statser_config:get_rate_limits(),

    UdpChild =
        case statser_config:udp_is_enabled(UdpConfig) of
            true -> [worker(udp_listener, statser_listener_udp, [UdpConfig])];
            false -> []
        end,

    ProtobufSup =
        case statser_config:protobuf_is_enabled(ProtobufConfig) of
            true ->
                [
                    worker(
                        protobuf_listeners,
                        statser_listeners_parent,
                        [
                            #listener_config{
                                supervisor = protobuf_listeners,
                                child_name = statser_listener_proto,
                                port = ProtobufConfig#protobuf_config.port,
                                listeners = 10
                            }
                        ]
                    )
                ];
            false ->
                []
        end,

    ?LOG_INFO("start listening for API requests on port ~w", [ApiConfig#api_config.port]),

    Children = [
        worker(
            listeners,
            statser_listeners_parent,
            [
                #listener_config{
                    supervisor = listeners,
                    child_name = statser_listener,
                    port = TcpConfig#tcp_config.port,
                    listeners = 20,
                    options = [{packet, line}]
                }
            ]
        ),
        supervisor(metrics, statser_metrics_sup, []),
        % event manager
        worker(statser_event, statser_event, []),
        % health endpoint
        worker(health, statser_health, []),
        % metrics router
        worker(router, statser_router, []),
        % finder
        worker(finder, statser_finder, []),
        % instrumentation service
        worker(instrumentation, statser_instrumentation, []),
        % metrics watcher
        worker(metrics_watcher, statser_metrics_watcher, []),
        % dispatcher
        worker(dispatcher, statser_dispatcher, []),
        % rate limiters
        worker(
            create_limiter,
            statser_rate_limiter,
            [create_limiter, <<"creates">>, Limits#rate_limit_config.creates_per_sec]
        ),
        worker(
            update_limiter,
            statser_rate_limiter,
            [update_limiter, <<"updates">>, Limits#rate_limit_config.updates_per_sec]
        ),
        % API
        worker(api, elli, [[{callback, statser_api}, {port, ApiConfig#api_config.port}]]),

        % REPLICATION
        % discoverer
        worker(discoverer, statser_discoverer, [])
    ],

    SupFlags = #{strategy => one_for_one, intensity => 5, period => 10},
    {ok, {SupFlags, Children ++ UdpChild ++ ProtobufSup}}.

%%%===================================================================
%%% Internal functions
%%%===================================================================

worker(Id, Mod, Args) ->
    #{id => Id, start => {Mod, start_link, Args}}.

supervisor(Id, Mod, Args) ->
    #{id => Id, start => {Mod, start_link, Args}, type => supervisor}.
