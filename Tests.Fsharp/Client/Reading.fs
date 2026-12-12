module Tests.Client.Reading

open System
open System.Text
open System.Threading
open System.Threading.Tasks
open FSharp.Control
open FsUnit.Xunit
open Xunit
open UmaDb.Client.ClientBuilder
open UmaDb.Client.Errors
open UmaDb.Client.Query
open UmaDb.Client.Event
open UmaDb.Client.Operations


[<Fact>]
let ``Read throws when cancellation is requested before starting`` () =
    use umaClient = connect "localhost" 50002 |> build
    use cts = new CancellationTokenSource()
    cts.Cancel()

    let query: Query = []
    let options = QueryOptions.defaults

    let work () =
        readWithOptions umaClient cts.Token query options
        |> TaskSeq.iter (fun _ -> ())
        :> Task

    Assert.ThrowsAsync<OperationCanceledException>(work)

[<Fact>]
let ``Subscribe throws when cancelled during stream`` () =
    use umaClient = connect "localhost" 50002 |> build
    let query: Query = []

    let work () =
        task {
            use ctsInner = new CancellationTokenSource()
            let seq = subscribe umaClient ctsInner.Token query QueryOptions.defaults
            do! (TaskSeq.iter (fun _ -> ctsInner.Cancel()) seq |> Async.AwaitTask)
        }
        :> Task

    Assert.ThrowsAsync<CancelledException>(work) |> ignore

[<Fact>]
let ``When events were appended then reading with correct types and tags retrieve them`` () =
    task {
        // Arrange
        let tags = ["tag1"; "tag2"]
        let expectedEvent = { EventType = Guid.NewGuid().ToString()
                              Data = ReadOnlyMemory(Encoding.UTF8.GetBytes "test")
                              Tags = Some tags
                              Metadata = None
                              Id = None }
        let uma = connect "localhost" 50002 |> build
        let events: UmaEvent list = [ expectedEvent ]
        // Act
        let! appendResponse =
            appendOperation events
            |> append uma CancellationToken.None
        let! events, position = readList uma [{Tags = tags; Types = [expectedEvent.EventType]}]
        // Assert
        match appendResponse with
        | Ok head -> head |> should be (greaterThan 0L)
        | Error err -> failwith (err.ToString())
        events.Length |> should equal 1
        let actualEvent = events[0].Event
        actualEvent.EventType |> should equal expectedEvent.EventType
        actualEvent.Data.ToArray() |> should equal (expectedEvent.Data.ToArray())
        actualEvent.Tags |> should equal expectedEvent.Tags
        actualEvent.Id |> Option.isSome |> should be True
        position |> Option.isSome |> should be True
        position |> Option.iter (fun p -> p |> should be (greaterThanOrEqualTo 0L))
    }

[<Fact>]
let ``When events are appended and failCondition fails then IntegrationError is returned`` () =
    task {
        // Arrange
        let tags = ["tag1"; "tag2"]
        let expectedEvent = { EventType = Guid.NewGuid().ToString()
                              Data = ReadOnlyMemory(Encoding.UTF8.GetBytes "test")
                              Metadata = None
                              Tags = Some tags
                              Id = None }
        let query = [{Tags = tags; Types = [expectedEvent.EventType]}]
        let uma = connect "localhost" 50002 |> build
        let events: UmaEvent list = [ expectedEvent ]
        // Act
        let! firstAppendResponse =
            appendOperation events
            |> failIfMatch query
            |> append uma CancellationToken.None
        let! secondAppendResponse =
            appendOperation events
            |> failIfMatch query
            |> append uma CancellationToken.None
        // Assert
        firstAppendResponse.IsOk |> should be True
        secondAppendResponse.IsError |> should be True
        match secondAppendResponse with
        | Ok _ -> failwith "Expected Error (IntegrityError.ErrorMessage)"
        | Error (IntegrityError.ErrorMessage msg) -> msg |> should haveSubstring "condition failed: "
    }
    
[<Fact>]
let ``idempotent append with same id returns same commit position`` () =
    task {
        // Arrange
        let uma = connect "localhost" 50002 |> build
        let tags = ["tag1"; "tag2"]
        let evtType = "WhateverType"
        let query: Query = [{Tags=tags; Types = [evtType]}]
        let id = Guid.NewGuid()
        let! _, after = readList uma query
        let evt1 = { EventType = evtType
                     Data = ReadOnlyMemory(Encoding.UTF8.GetBytes "test")
                     Tags = Some tags
                     Metadata = None
                     Id = Some id }
        let evt2 = { EventType = evtType
                     Data = ReadOnlyMemory(Encoding.UTF8.GetBytes "test")
                     Tags = Some tags
                     Metadata = None
                     Id = Some id }
        // Act
        let! appendResponse1 = append uma CancellationToken.None (appendOperation [evt1] |> failIfMatch query |> withAfter after)
        let! appendResponse2 = append uma CancellationToken.None (appendOperation [evt2] |> failIfMatch query |> withAfter after)
        // Assert
        appendResponse1.IsOk |> should be True
        appendResponse2.IsOk |> should be True
        appendResponse1 |> should equal appendResponse2
    }

[<Fact>]
let ``can get head position`` () =
    task {
        use uma = connect "localhost" 50002 |> build
        let! head = readHead uma CancellationToken.None
        head |> Option.isSome |> should be True
    }

[<Fact>]
let ``can get server info`` () =
    task {
        use uma = connect "localhost" 50002 |> build
        let! info = readServerInfo uma CancellationToken.None
        info |> should equal { Version = "0.8.7"; ProtocolVersion = 2 }
    }

[<Fact>]
let ``append returns commit position`` () =
    task {
        use uma = connect "localhost" 50002 |> build
        let tag = $"pos-{Guid.NewGuid()}"
        let evt = { EventType = "OrderCreated"
                    Data = ReadOnlyMemory Array.empty
                    Tags = Some [tag]
                    Metadata = None
                    Id = None }
        let! response = appendOperation [evt] |> append uma CancellationToken.None
        match response with
        | Ok position -> position |> should be (greaterThan 0L)
        | Error err -> failwith (err.ToString())
    }

[<Fact>]
let ``can read backwards`` () =
    task {
        use uma = connect "localhost" 50002 |> build
        let tag = $"back-{Guid.NewGuid()}"
        let events =
            [ { EventType = "A"; Data = ReadOnlyMemory [|1uy|]; Tags = Some [tag]; Id = None; Metadata = None }
              { EventType = "B"; Data = ReadOnlyMemory [|2uy|]; Tags = Some [tag]; Id = None; Metadata = None }
              { EventType = "C"; Data = ReadOnlyMemory [|3uy|]; Tags = Some [tag]; Id = None; Metadata = None } ]
        let! _ = appendOperation events |> append uma CancellationToken.None
        let query = [{ Tags = [tag]; Types = ["A"; "B"; "C"] }]
        let options = QueryOptions.defaults |> QueryOptions.backwards |> QueryOptions.limit 2
        let! eventsRead =
            readWithOptions uma CancellationToken.None query options
            |> TaskSeq.toListAsync
        eventsRead.Length |> should equal 2
        eventsRead[0].Event.EventType |> should equal "C"
        eventsRead[1].Event.EventType |> should equal "B"
    }

[<Theory>]
[<InlineData(false, "C")>]
[<InlineData(true, "A")>]
let ``after is exclusive in the direction of the read`` (backwards: bool) (expected: string) =
    task {
        use uma = connect "localhost" 50002 |> build
        let tag = $"after-{Guid.NewGuid()}"
        let events =
            [ for evtType in ["A"; "B"; "C"] ->
                { EventType = evtType; Data = ReadOnlyMemory [|1uy|]; Tags = Some [tag]; Id = None; Metadata = None } ]
        let! _ = appendOperation events |> append uma CancellationToken.None
        let query = [{ Tags = [tag]; Types = [] }]
        let! all, _ = readList uma query
        let options = { (QueryOptions.defaults |> QueryOptions.after all[1].Position) with Backwards = backwards }
        let! eventsRead =
            readWithOptions uma CancellationToken.None query options
            |> TaskSeq.toListAsync
        eventsRead |> List.map _.Event.EventType |> should equal [expected]
    }

[<Fact>]
let ``negative after is rejected when reading, subscribing and appending`` () =
    task {
        use uma = connect "localhost" 50002 |> build
        let ct = CancellationToken.None
        let tag = $"neg-{Guid.NewGuid()}"
        let query = [{ Tags = [tag]; Types = [] }]
        let evt = { EventType = "A"; Data = ReadOnlyMemory [|1uy|]; Tags = Some [tag]; Id = None; Metadata = None }
        let options = QueryOptions.defaults |> QueryOptions.after -1L
        let! _ = appendOperation [evt] |> append uma ct

        let! _ = Assert.ThrowsAsync<ArgumentOutOfRangeException>(fun () ->
            readWithOptions uma ct query options |> TaskSeq.toListAsync :> Task)
        let! _ = Assert.ThrowsAsync<ArgumentOutOfRangeException>(fun () ->
            subscribe uma ct query options |> TaskSeq.tryHead :> Task)
        let! _ = Assert.ThrowsAsync<ArgumentOutOfRangeException>(fun () ->
            appendOperation [evt] |> failIfMatch query |> withAfter (Some -1L) |> append uma ct :> Task)
        ()
    }

[<Fact>]
let ``consistency boundary read then append with condition after head`` () =
    task {
        use uma = connect "localhost" 50002 |> build
        let tag = $"cb-{Guid.NewGuid()}"
        let evtType = "OrderCreated"
        let query: Query = [{ Tags = [tag]; Types = [evtType] }]
        let evt1 = { EventType = evtType
                     Data = ReadOnlyMemory(Encoding.UTF8.GetBytes """{"OrderId":"00000000-0000-0000-0000-000000000001","Amount":1}""")
                     Metadata = None
                     Tags = Some [tag]
                     Id = None }
        let! _ = appendOperation [evt1] |> failIfMatch query |> append uma CancellationToken.None
        do! readWithOptions uma CancellationToken.None query QueryOptions.defaults
            |> TaskSeq.iter (fun _ -> ())
        let! after = readHead uma CancellationToken.None
        let evt2 = { EventType = evtType
                     Data = ReadOnlyMemory(Encoding.UTF8.GetBytes """{"OrderId":"00000000-0000-0000-0000-000000000002","Amount":2}""")
                     Tags = Some [tag]
                     Metadata = None
                     Id = None }
        let! _ = appendOperation [evt2] |> failIfMatch query |> withAfter after |> append uma CancellationToken.None
        let! events, _ = readList uma query
        events.Length |> should equal 2
    }

[<Fact>]
let ``metadata roundtrips`` () =
    task {
        use uma = connect "localhost" 50002 |> build
        let tag = $"meta-{Guid.NewGuid()}"
        let metadata = Map [("CorrelationId", "abc-123"); ("Source", "checkout-api")]
        let events =
            [ { EventType = "A"; Data = ReadOnlyMemory [|1uy|]; Tags = Some [tag]; Id = None; Metadata = None }
              { EventType = "C"; Data = ReadOnlyMemory [|3uy|]; Tags = Some [tag]; Id = None; Metadata = Some metadata } ]
        let! _ = appendOperation events |> append uma CancellationToken.None
        let query = [{ Tags = [tag]; Types = ["A"; "B"; "C"] }]
        let! events, _ = readList uma query
        events.Length |> should equal 2
        events[0].Event.Metadata |> should equal None
        events[1].Event.Metadata |> should equal (Some metadata)
    }

[<Fact>]
let ``tracking info given on append roundtrips on the sequenced event`` () =
    task {
        use uma = connect "localhost" 50002 |> build
        let tag = $"tracking-{Guid.NewGuid()}"
        let source = $"source-{Guid.NewGuid()}"
        let! existing = readTrackingInfo uma CancellationToken.None source
        let position = (existing |> Option.defaultValue 0L) + 1L
        let evt = { EventType = "A"; Data = ReadOnlyMemory [|1uy|]; Tags = Some [tag]; Id = None; Metadata = None }
        let! _ = appendOperation [evt] |> track source position |> append uma CancellationToken.None
        let query = [{ Tags = [tag]; Types = ["A"] }]
        let! events, _ = readList uma query
        events.Length |> should equal 1
        events[0].TrackingInfo |> should equal (Some { Source = source; Position = position })
    }