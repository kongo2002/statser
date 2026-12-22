module Chart exposing (niceTicks, timeTicks, view)

import Html exposing (Html)
import Svg exposing (Svg)
import Svg.Attributes as A


width : Float
width =
    560


height : Float
height =
    240


margin : Float
margin =
    50


innerWidth : Float
innerWidth =
    width - 2 * margin


innerHeight : Float
innerHeight =
    height - 2 * margin


tickSize : Float
tickSize =
    6


view : String -> List ( Int, Float ) -> Html msg
view legend points =
    let
        times =
            List.map (Tuple.first >> toFloat) points

        values =
            List.map Tuple.second points

        latest =
            List.maximum times |> Maybe.withDefault 0

        ( tMin, tMax ) =
            domain times

        yTicks =
            let
                ( vMin, vMax ) =
                    domain values
            in
            niceTicks vMin vMax

        ( yMin, yMax ) =
            domain yTicks

        x t =
            scale ( tMin, tMax ) ( 0, innerWidth ) t

        y v =
            scale ( yMin, yMax ) ( innerHeight, 0 ) v

        line =
            points
                |> List.sortBy Tuple.first
                |> List.map (\( t, v ) -> fmt (x (toFloat t)) ++ "," ++ fmt (y v))
                |> String.join " L"

        xTick seconds =
            tick (translate (x (latest - toFloat seconds)) innerHeight)
                (A.y2 (fmt tickSize))
                (A.y (fmt (tickSize + 3)) :: A.dy "0.71em" :: [ A.textAnchor "middle" ])
                (relativeTime seconds)

        yTick v =
            tick (translate 0 (y v))
                (A.x2 (fmt -tickSize))
                (A.x (fmt -(tickSize + 3)) :: A.dy "0.32em" :: [ A.textAnchor "end" ])
                (formatValue yTicks v)
    in
    Svg.svg [ A.width (fmt width), A.height (fmt height), A.viewBox ("0 0 " ++ fmt width ++ " " ++ fmt height) ]
        [ Svg.g [ A.transform (translate margin margin) ]
            [ Svg.path
                [ A.class "line"
                , A.d
                    (if List.isEmpty points then
                        ""

                     else
                        "M" ++ line
                    )
                ]
                []
            , Svg.text_ [ A.class "legend", A.x "10", A.y "20" ] [ Svg.text legend ]
            , Svg.g [ A.class "axis" ]
                (axisLine ("M0," ++ fmt innerHeight ++ "H" ++ fmt innerWidth)
                    :: List.map xTick (timeTicks (round (tMax - tMin)))
                )
            , Svg.g [ A.class "axis" ]
                (axisLine ("M0,0V" ++ fmt innerHeight) :: List.map yTick yTicks)
            ]
        ]


axisLine : String -> Svg msg
axisLine d =
    Svg.path [ A.class "domain", A.d d ] []


tick : String -> Svg.Attribute msg -> List (Svg.Attribute msg) -> String -> Svg msg
tick position mark labelAttrs label =
    Svg.g [ A.transform position ]
        [ Svg.line [ mark ] []
        , Svg.text_ labelAttrs [ Svg.text label ]
        ]


{-| Evenly spaced ticks at 1, 2 or 5 times a power of ten that cover the range.
-}
niceTicks : Float -> Float -> List Float
niceTicks low high =
    let
        ( lo, hi ) =
            if low == high then
                ( low - 1, high + 1 )

            else
                ( low, high )

        raw =
            (hi - lo) / 5

        magnitude =
            10 ^ toFloat (floor (logBase 10 raw))

        step =
            List.filter (\m -> m * magnitude >= raw) [ 1, 2, 5, 10 ]
                |> List.head
                |> Maybe.withDefault 10
                |> (*) magnitude

        first =
            floor (lo / step)

        last =
            ceiling (hi / step)
    in
    List.range first last |> List.map (\i -> toFloat i * step)


{-| Seconds before the latest sample to put a tick at, at most six of them.
-}
timeTicks : Int -> List Int
timeTicks span =
    let
        step =
            [ 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600 ]
                |> List.filter (\s -> span // s <= 5)
                |> List.head
                |> Maybe.withDefault 3600
    in
    List.range 0 (span // step) |> List.map ((*) step)


relativeTime : Int -> String
relativeTime seconds =
    if seconds == 0 then
        "now"

    else if modBy 60 seconds == 0 then
        "-" ++ String.fromInt (seconds // 60) ++ "m"

    else
        "-" ++ String.fromInt seconds ++ "s"


formatValue : List Float -> Float -> String
formatValue ticks v =
    let
        step =
            case ticks of
                a :: b :: _ ->
                    b - a

                _ ->
                    1

        decimals =
            max 0 -(floor (logBase 10 step))

        factor =
            10 ^ toFloat decimals
    in
    String.fromFloat (toFloat (round (v * factor)) / factor)


domain : List Float -> ( Float, Float )
domain xs =
    ( List.minimum xs |> Maybe.withDefault 0, List.maximum xs |> Maybe.withDefault 0 )


scale : ( Float, Float ) -> ( Float, Float ) -> Float -> Float
scale ( d0, d1 ) ( r0, r1 ) v =
    if d0 == d1 then
        (r0 + r1) / 2

    else
        r0 + (v - d0) / (d1 - d0) * (r1 - r0)


translate : Float -> Float -> String
translate dx dy =
    "translate(" ++ fmt dx ++ "," ++ fmt dy ++ ")"


fmt : Float -> String
fmt =
    String.fromFloat
