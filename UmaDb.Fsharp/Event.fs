/// <summary>Event and tracking types for UmaDB (DCB-compliant).</summary>
module UmaDb.Client.Event

open System
open UmaDb.Core

/// <summary>Single event to append or as read from the log. <c>Id</c> can be set for idempotent appends.</summary>
type UmaEvent =
    { EventType: string
      Data: ReadOnlyMemory<byte>
      Tags: string list option
      Metadata: Map<string, string> option
      Id: Guid option }

/// <summary>Upstream source and position for exactly-once ingestion (stored atomically with appended events).</summary>
type UmaTrackingInfo =
    { Source: string
      Position: int64 }

/// <summary>Event together with its sequence position in the log (DCB read result).</summary>
type SequencedUmaEvent =
    { Position: int64
      Event: UmaEvent
      TrackingInfo: UmaTrackingInfo option }

/// <summary>Information about the connected UmaDB server: release version (e.g. "0.8.7") and wire protocol version (1 = 0.7.x, 2 = 0.8.1+).</summary>
type UmaServerInfo =
    { Version: string
      ProtocolVersion: int }

module internal Conversion =
    let toUmaEvent (e: Event): UmaEvent =
        { EventType = e.EventType
          Data = ReadOnlyMemory(e.Data)
          Tags =
              if e.Tags = null || e.Tags.Count = 0 then
                  None
              else
                  Some(List.ofSeq e.Tags)
          Metadata =
              if e.Metadata = null || e.Metadata.Count = 0 then
                  None
              else
                  // Map.ofSeq is last-wins, so any stray duplicate keys from legacy events don't throw.
                  Some(e.Metadata |> Seq.map (fun m -> m.Key, m.Value) |> Map.ofSeq)
          Id =
              if String.IsNullOrEmpty e.Uuid then
                  None
              else
                  match Guid.TryParse e.Uuid with
                  | true, guid -> Some guid
                  | false, _ -> None }

    let toSequencedUmaEvent (e: SequencedEvent): SequencedUmaEvent =
        { Position = int64 e.Position
          Event = toUmaEvent e.Event
          TrackingInfo =
              if box e.TrackingInfo = null then
                  None
              else
                  Some { Source = e.TrackingInfo.Source; Position = int64 e.TrackingInfo.Position } }

    let fromUmaEvent (e: UmaEvent): Event =
        { EventType = e.EventType
          Tags =
              match e.Tags with
              | Some tags -> ResizeArray(tags)
              | None -> ResizeArray()
          Data =
              if e.Data.IsEmpty then
                  Array.empty
              else
                  e.Data.ToArray()
          Uuid =
              match e.Id with
              | Some id -> id.ToString()
              | None -> Guid.NewGuid().ToString()
          Metadata =
              match e.Metadata with
              | Some metadata ->
                  ResizeArray(metadata |> Map.toSeq |> Seq.map (fun (k, v) -> { Key = k; Value = v }))
              | None -> ResizeArray()
        }

    let private eventsToList (events: ResizeArray<SequencedEvent>): SequencedUmaEvent list =
        if events = null || events.Count = 0 then
            []
        else
            events
            |> Seq.map toSequencedUmaEvent
            |> List.ofSeq

    let toSequencedUmaEventList (response: ReadResponse): SequencedUmaEvent list =
        eventsToList response.Events

    let toSubscribeUmaEventList (response: SubscribeResponse): SequencedUmaEvent list =
        eventsToList response.Events


let inline toNullableUInt64 (value: int64 option) =
    match value with
    | Some v -> Nullable(uint64 v)
    | None -> Nullable()


/// Converts an `after` position. A negative value would wrap to a huge uint64, so it is rejected.
let internal toNullableAfter (after: int64 option) =
    after |> Option.iter (fun position -> ArgumentOutOfRangeException.ThrowIfNegative(position, "after"))
    toNullableUInt64 after


let inline toNullableUInt32 (value: int option) =
    match value with
    | Some v -> Nullable(uint32 v)
    | None -> Nullable()