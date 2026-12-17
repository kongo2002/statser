module ChartTest exposing (suite)

import Chart
import Expect
import Test exposing (Test, describe, test)


suite : Test
suite =
    describe "Chart"
        [ describe "niceTicks"
            [ test "covers the range in whole steps" <|
                \_ -> Chart.niceTicks 0 2.8 |> Expect.equal [ 0, 1, 2, 3 ]
            , test "starts below a positive minimum" <|
                \_ -> Chart.niceTicks 3 7.5 |> Expect.equal [ 3, 4, 5, 6, 7, 8 ]
            , test "spreads a flat series around its value" <|
                \_ -> Chart.niceTicks 0 0 |> Expect.equal [ -1, -0.5, 0, 0.5, 1 ]
            ]
        , describe "timeTicks"
            [ test "uses at most six ticks" <|
                \_ -> Chart.timeTicks 190 |> Expect.equal [ 0, 60, 120, 180 ]
            , test "uses ten second steps for short spans" <|
                \_ -> Chart.timeTicks 20 |> Expect.equal [ 0, 10, 20 ]
            , test "has a single tick for a single sample" <|
                \_ -> Chart.timeTicks 0 |> Expect.equal [ 0 ]
            ]
        ]
