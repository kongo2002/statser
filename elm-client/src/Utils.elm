module Utils exposing (formatTimestamp, splitByCommas, tryFloat, tryInt)

import Regex
import Time exposing (Month(..), Posix)


tryInt : String -> Maybe Int
tryInt input =
    String.toInt input


tryFloat : String -> Maybe Float
tryFloat input =
    String.toFloat input


splitByCommas : String -> List String
splitByCommas input =
    let
        rgx =
            Regex.fromString "[ \\t,]+" |> Maybe.withDefault Regex.never

        parts =
            Regex.split rgx input
    in
    List.filter (String.isEmpty >> not) parts


formatTimestamp : Posix -> String
formatTimestamp time =
    let
        part toPart =
            toPart Time.utc time |> String.fromInt |> String.padLeft 2 '0'

        date =
            [ part Time.toYear, monthNumber (Time.toMonth Time.utc time), part Time.toDay ]

        clock =
            [ part Time.toHour, part Time.toMinute, part Time.toSecond ]
    in
    String.join "-" date ++ " " ++ String.join ":" clock ++ " UTC"


monthNumber : Month -> String
monthNumber month =
    case month of
        Jan ->
            "01"

        Feb ->
            "02"

        Mar ->
            "03"

        Apr ->
            "04"

        May ->
            "05"

        Jun ->
            "06"

        Jul ->
            "07"

        Aug ->
            "08"

        Sep ->
            "09"

        Oct ->
            "10"

        Nov ->
            "11"

        Dec ->
            "12"
