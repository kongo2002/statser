module Main exposing (main)

import Api
import Browser
import Browser.Navigation
import Dict
import Fields
import Http
import Ports
import Routing
import Time
import Types exposing (Command(..), Flags, Model, Msg(..), Route, Stat, StatHistory)
import Url
import View


defaultLiveMetric : String
defaultLiveMetric =
    "committed-points"


historyEntries : Int
historyEntries =
    20


emptyModel : Browser.Navigation.Key -> Route -> Model
emptyModel key route =
    let
        history =
            StatHistory 0 Dict.empty
    in
    Model route key history Dict.empty [] defaultLiveMetric [] [] [] [] Fields.empty


init : Flags -> Url.Url -> Browser.Navigation.Key -> ( Model, Cmd Msg )
init _ location key =
    let
        route =
            Routing.parse location
    in
    ( emptyModel key route, Cmd.batch (Api.fetch route) )


update : Msg -> Model -> ( Model, Cmd Msg )
update msg model =
    case msg of
        Tick ->
            ( model, Cmd.batch [ Api.fetchMetrics ] )

        NavigationChange location ->
            let
                newRoute =
                    Routing.parse location

                newModel =
                    { model | route = newRoute }
            in
            ( newModel, Cmd.batch (Api.fetch newRoute) )

        NavigationRequest request ->
            case request of
                Browser.Internal url ->
                    ( model
                    , Browser.Navigation.pushUrl model.key (Url.toString url)
                    )

                Browser.External url ->
                    ( model, Browser.Navigation.load url )

        StatsUpdate result ->
            loaded "metrics"
                (\( newStats, newHealths, ts ) ->
                    { model
                        | stats = newStats
                        , healths = newHealths
                        , history = toHistory model.history ts newStats
                    }
                )
                model
                result

        NodesUpdate result ->
            loaded "nodes" (\nodes -> { model | nodes = nodes }) model result

        AggregationsUpdate result ->
            loaded "aggregation rules" (\aggregations -> { model | aggregations = aggregations }) model result

        StoragesUpdate result ->
            loaded "storage rules" (\storages -> { model | storages = storages }) model result

        RateLimitsUpdate result ->
            loaded "rate limits" (\rateLimits -> { model | rateLimits = rateLimits }) model result

        BoolResult command result ->
            let
                outcome =
                    commandOutcome command
            in
            case result of
                Ok True ->
                    ( model, Cmd.batch [ Ports.notification ( outcome.success, "primary" ), outcome.refresh ] )

                _ ->
                    ( model, Ports.notification ( outcome.failure, "danger" ) )

        PickLiveMetric metric ->
            ( { model | liveMetric = metric }, Cmd.none )

        AddNode ->
            ( model, Api.addNode model.forms.nodeName )

        RemoveNode node ->
            ( model, Api.removeNode node )

        AddAggregation ->
            ( model, Api.addAggregation (Fields.getAggregation model.forms) )

        AddStorage ->
            ( model, Api.addStorage (Fields.getStorage model.forms) )

        UpdateRateLimits ->
            ( model, Api.updateRateLimits (Fields.getRateLimits model.rateLimits model.forms) )

        SetField key value ->
            ( { model | forms = Fields.setField key value model.forms }, Cmd.none )


loaded : String -> (a -> Model) -> Model -> Result Http.Error a -> ( Model, Cmd Msg )
loaded what apply model result =
    case result of
        Ok value ->
            ( apply value, Cmd.none )

        Err _ ->
            ( model, Ports.notification ( "failed to load " ++ what, "danger" ) )


commandOutcome : Command -> { success : String, failure : String, refresh : Cmd Msg }
commandOutcome command =
    case command of
        AddNodeCommand ->
            { success = "successfully connected", failure = "failed to connect to node", refresh = Api.fetchNodes }

        RemoveNodeCommand ->
            { success = "successfully disconnected"
            , failure = "failed to disconnect from node"
            , refresh = Api.fetchNodes
            }

        AddAggregationCommand ->
            { success = "successfully added new aggregation rule"
            , failure = "failed to add new aggregation rule"
            , refresh = Api.fetchAggregations
            }

        AddStorageCommand ->
            { success = "successfully added new storage rule"
            , failure = "failed to add new storage rule"
            , refresh = Api.fetchStorages
            }


toHistory : StatHistory -> Int -> Dict.Dict String Stat -> StatHistory
toHistory history ts stats =
    let
        inits =
            List.repeat (historyEntries - 1) ( ts, 0.0 )

        empties =
            List.foldl (\_ ( last, acc ) -> ( last - 10, ( last - 10, 0.0 ) :: acc )) ( ts, [] ) inits
                |> Tuple.second
                |> List.reverse

        update0 k stat hist =
            case Dict.get k hist.entries of
                Just stats_ ->
                    let
                        stats0 =
                            ( ts, stat.value ) :: stats_

                        stats1 =
                            List.take historyEntries stats0

                        es =
                            Dict.insert k stats1 hist.entries
                    in
                    { hist | entries = es }

                Nothing ->
                    let
                        stats_ =
                            ( ts, stat.value ) :: empties

                        es =
                            Dict.insert k stats_ hist.entries
                    in
                    { hist | entries = es }
    in
    Dict.foldr update0 history stats


subTicks : Model -> Sub Msg
subTicks _ =
    Time.every 10000.0 (always Tick)


main : Program Flags Model Msg
main =
    Browser.application
        { init = init
        , view = View.document
        , update = update
        , onUrlChange = NavigationChange
        , onUrlRequest = NavigationRequest
        , subscriptions = subTicks
        }
