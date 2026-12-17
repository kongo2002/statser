-module(test_util).

-ifdef(TEST).

-export([with_tempfile/1]).

with_tempfile(Fun) ->
    TempFile = string:trim(os:cmd("mktemp"), trailing, "\r\n"),
    try
        Fun(TempFile)
    after
        file:delete(TempFile)
    end.

-endif.
