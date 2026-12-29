defmodule GravitonMQ.Queue.State do
  @moduledoc """
  Bounded, deterministic state of one in-memory queue incarnation.

  `messages` owns content exactly once, whether ready or claimed. `ready`
  contains only message identities, and `claims` contains only ownership data.
  `deadlines` indexes expiring ready messages by absolute milliseconds and ID.
  It contains no payload and is reconstructed from the messages on recovery.
  Consumer generations are node-wide admission leases, independent of any
  protocol channel, handle, or connection generation. Each `lease_deadlines`
  entry identifies a retained consumer. A nil deadline marks an active lease,
  an integer its absolute expiration time in Unix milliseconds.
  """

  @enforce_keys [:node_id, :incarnation, :limits]
  defstruct [
    :node_id,
    :incarnation,
    :limits,
    profile: :memory,
    messages: %{},
    ready: {[], []},
    deadlines: :gb_sets.empty(),
    ready_count: 0,
    claims: %{},
    consumers: %{},
    lease_deadlines: %{},
    # Bounded tag table per retained publisher. Counters and age index
    # are derived from records on recovery, never trusted from a snapshot.
    publications: %{},
    pending_publications: 0,
    partial_publications: 0,
    publication_bytes: 0,
    publication_times: :gb_sets.empty(),
    message_count: 0,
    bytes: 0,
    event_sequence: 0,
    delivery_sequence: 0,
    last_registration_generation: -1
  ]

  @opaque t :: %__MODULE__{}
end
