module UtilsTest exposing (suite)

import Expect
import Test exposing (Test, describe, test)
import Time
import Utils


suite : Test
suite =
    describe "Utils.formatTimestamp"
        [ test "zero-pads all parts" <|
            \_ ->
                Time.millisToPosix 1767323045000
                    |> Utils.formatTimestamp
                    |> Expect.equal "2026-01-02 03:04:05 UTC"
        ]
