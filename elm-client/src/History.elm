module History exposing (History, empty, record)

import Dict exposing (Dict)


{-| Samples per stat name, newest first.
-}
type alias History =
    Dict String (List ( Int, Float ))


maxEntries : Int
maxEntries =
    20


empty : History
empty =
    Dict.empty


record : Int -> Dict String { a | value : Float } -> History -> History
record timestamp stats history =
    let
        add name stat =
            Dict.update name
                (Maybe.withDefault []
                    >> (::) ( timestamp, stat.value )
                    >> List.take maxEntries
                    >> Just
                )
    in
    Dict.foldl add history stats
