module Routing exposing (parse, routeToPath)

import Types
import Url
import Url.Parser exposing ((</>), Parser, fragment, map, string)


dashboard : String
dashboard =
    "#"


control : String
control =
    "#control"


settings : String
settings =
    "#settings"


routeToPath : Types.Route -> String
routeToPath route =
    case route of
        Types.Dashboard ->
            dashboard

        Types.Control ->
            control

        Types.Settings ->
            settings


parse : Url.Url -> Types.Route
parse location =
    case Url.Parser.parse matchers location of
        Just route ->
            route

        Nothing ->
            Types.Dashboard


matchers : Parser (Types.Route -> a) a
matchers =
    let
        frag =
            string </> string </> fragment identity

        toRoute _ _ arg =
            case arg of
                Just "" ->
                    Types.Dashboard

                Just "control" ->
                    Types.Control

                Just "settings" ->
                    Types.Settings

                _ ->
                    Types.Dashboard
    in
    map toRoute frag
