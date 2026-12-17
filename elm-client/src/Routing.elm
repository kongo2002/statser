module Routing exposing (parse, routeToPath)

import Types
import Url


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
parse url =
    case url.fragment of
        Just "control" ->
            Types.Control

        Just "settings" ->
            Types.Settings

        _ ->
            Types.Dashboard
