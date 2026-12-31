defmodule GravitonMQ.AMQP10Client do
  @moduledoc """
  Independently supervised AMQP 1.0 network client.

  SASL is opt-in: `sasl: :none` (default, raw `AMQP 0 1 0 0`), `:anonymous`,
  `{:anonymous, trace}`, `{:plain, username, password}` or
  `{:plain, username, password, authzid: authzid}`; `password` may be a
  zero-arity function evaluated once per connect, in the owner, after the
  socket connects and before the `sasl_timeout` deadline is armed. It must
  return promptly (e.g. read an already-loaded secret): a blocking provider
  blocks the owner and no SASL deadline bounds it; a raise or a non-binary
  result disconnects with `:invalid_sasl_credentials`. PLAIN over `:tcp` or `:ws`
  requires `allow_insecure_plain: true`; `sasl_timeout` (1..10_000 ms,
  default 5_000) bounds the exchange. A SASL client never falls back to raw
  AMQP. Failures disconnect with `{:sasl, :auth | :sys | :sys_perm | :sys_temp
  | {:unknown, code}}`, `:sasl_not_offered`, `:sasl_mechanism_not_offered`,
  `:sasl_protocol_error`, `:sasl_timeout` or `:invalid_sasl_credentials`.
  The profile uses non-dynamic termini (volatile by default), format-zero
  messages and unsettled senders. Durable Targets require receiver-settle-mode
  second. All other Links use receiver-first settlement.
  TCP and verified TLS are available. With a host-provided HTTP.WebSocket
  driver, use `:ws` or `:wss` and `websocket_path` (default `"/amqp"`).

  `reconnect: [max_attempts: 0..100 (default 0), delay: 1..60_000 (250),
  max_delay: delay..60_000 (5_000)]` opens a **new** Connection after a
  transient loss (TCP close/error, receive idle or open timeout, SASL timeout
  or `sys-temp`, an unrequested peer Close without error or with
  `amqp:connection:forced`), waiting `min(max_delay, delay * 2^(n-1))` ms
  before attempt n (no jitter). The budget resets when the peer's Open
  arrives. Authentication, TLS-trust and protocol failures, host `close/1` and
  an exhausted budget stop the owner (`status/1` `owner: :stopped`) without
  exiting it. The observer receives `{:reconnecting, n}`,
  `{:reconnect_exhausted, n}` (only if `max_attempts > 0`), and after every
  reconnect `{:restored, {:session, sid} | {:link, sid, link}, result}` per
  Session/Link the host had successfully declared, then
  `{:restore_complete, %{restored: n, failed: m}}`. Between connections
  commands return `{:error, :disconnected}`; commands on an item still being
  restored return `{:error, :restoring}`. In-flight operations complete
  with `{:unknown, _}` or `{:error, _}` at loss and are never replayed.
  Old delivery references return `{:error, :stale_delivery}`. Resending
  an `{:unknown, _}` publication may duplicate it (at-least-once).

  After reconnect use `request/5` for fresh credit by default. The optional
  `reconnect_credit: {slots, bytes}` submits one request for each successfully
  restored receiver. Its separate `{:restored, {:credit, sid, link}, result}`
  counts in the restoration totals. A refused grant leaves the receiver
  attached. Initial attachments and same-Session reattachments after
  `suspend/3` always require manual credit. Unused credit never carries
  over to a new Connection. Sender and receiver delivery recovery are opt-in via
  `attach/5`. For process restart set `persistence: [directory: absolute_path]`
  on Linux. While restoring a checkpoint, `open_session/3`, `attach/5` and
  `recover_link/4` return `{:error, :restoring}` until `:restore_complete`.
  Successful Session and Link declarations and resumable delivery
  tags are synchronized before host notification. Use a private directory and
  keep both containers, address, port, transport and SASL identity stable.
  Neither credentials nor payloads are persisted.

  Commands return local admission `{:ok, reference}`. The caller then receives
  `{:graviton_mq, client, {:operation, reference, result}}`. Publication completes
  with a peer outcome, never merely a successful socket write. An interrupted
  possible send reports `{:unknown, reason}`. A known outcome followed by
  interrupted settlement retains that outcome.
  No memory outcome promises disk durability or consumer business processing.

  The observer receives connection/session/link events and
  `{:delivery, reference, session_id, link_identity, encoded_message, metadata}`
  in the same `{:graviton_mq, client, event}` envelope. Credit is bounded
  by both slots and worst-case message bytes. Settle
  each delivery explicitly. The observer's death closes the owned transport.
  Installing or starting this library does not start a broker.
  """

  alias GravitonMQ.AMQP10.Value
  alias GravitonMQ.Client.AMQP10

  @doc false
  def start_link(options) when is_function(options, 0), do: start_link(options.())

  def start_link(options) when is_list(options) do
    if Keyword.keyword?(options),
      do: AMQP10.start_link(Keyword.put_new(options, :observer, self())),
      else: {:error, :invalid_options}
  end

  def start_link(_options), do: {:error, :invalid_options}

  def child_spec(options) do
    options = Keyword.put_new(options, :observer, self())

    %{
      id: Keyword.get(options, :id, {__MODULE__, Keyword.get(options, :container_id)}),
      start: {__MODULE__, :start_link, [fn -> options end]},
      restart: :transient,
      type: :worker
    }
  end

  def open_session(client, identity, options \\ []),
    do: command(client, {:open_session, identity, options})

  @doc """
  Attach a named Link. Set `:address` to the AMQP string for the node.

  Set `:resume_timeout` to 1..300 seconds to request a resumable Source
  (receiver) or Target (sender) with expiry policy `link-detach`. Add
  `durable_terminus: true` to request `unsettled-state` durability from a
  supporting peer. A durable sender allows up to 16 outstanding publications.
  A GravitonMQ durable Target grants one credit by default, configurable up to
  16 per Link. Other resumable Links allow up to 64 concurrent deliveries when
  both endpoints allow frames of at least 4 KiB, and 16 otherwise. Session
  credit and byte limits also apply. Resumable Links do not support `suspend/3`.
  The complete recovery Attach must fit the peer frame limit.

  On reconnect the client sends a complete unsettled map to the original
  remote container only. Tags survive settlement interruptions, aborts
  remove them and an optional client checkpoint preserves them across
  restarts. Each resumed receiver delivery has a fresh reference and
  `metadata.resumed == true`. Settle it explicitly.
  For senders, inspect the `:sender_recovery` event and use `resume_message/6`.
  A changed container fails restoration with `:remote_container_changed`.
  A peer that cannot recover the Link must be handled by the caller.
  """
  def attach(client, session, name, role, options \\ [])

  def attach(client, session, name, role, options)
      when is_binary(name) and role in [:sender, :receiver],
      do: command(client, {:session, session, {:attach, {Value.string(name), role}, options}})

  def attach(_client, _session, _name, _role, _options), do: {:error, :invalid_link_identity}

  @doc """
  Recover a suspended Link by name and direction on the same Session.
  The partner must supply the missing terminus for the original address.
  A recovered receiver needs fresh credit.
  """
  def recover_link(client, session, name, role)
      when is_binary(name) and role in [:sender, :receiver],
      do: command(client, {:session, session, {:recover_link, {Value.string(name), role}}})

  def recover_link(_client, _session, _name, _role), do: {:error, :invalid_link_identity}

  @doc """
  Send authoritative, already encoded format-zero message bytes.

  The optional client setting `publication_window: {:fixed, k} | {:adaptive, k}`
  limits new sends per sender Link, including queued and unsettled operations
  (1..65_536). The default adds no limit. Adaptive admission accounts for
  credit, Session and writer headroom and recent Accepted completions. The
  first send may queue even at zero credit. On `{:error, :backpressure}` keep
  the message and its original deadline and retry after progress. Other
  operation, recovery and byte limits still apply.

  On a resumable sender supply a fresh `:delivery_tag` for each logical
  publication as an AMQP binary up to 32 bytes. Keep tags unique across
  reconnects and restarts while recovery is possible, even after local
  success. Use `resume_message/6` for a recovered publication.
  A persistent client accepts an optional `:recovery_id` of 1–64 bytes.
  It records the ID before transmission and the outcome class before reporting
  completion. After process restart the observer receives
  `{:recovered_publication, id, result}` until `ack_publication/2`.
  An interrupted send may be `:unknown`. No publication is automatically retried.
  """
  def send_message(client, session, link_identity, encoded_message, options \\ []),
    do: publish(client, :normal, session, link_identity, encoded_message, options)

  @doc """
  Like `send_message/5`, with no queueing before the first Transfer.

  Returns `{:error, :backpressure}` if an otherwise admissible send would
  have to wait for credit, a Session window or writer capacity. This result
  leaves no pending operation or checkpoint entry. The caller retains the
  message and may retry with the same tag and recovery ID.

  An admitted send returns `{:ok, reference}` and follows ordinary settlement
  and timeout rules. A fragmented message may still wait between frames.
  Checkpoint and transport writes can take time during this call. A call
  timeout or exit leaves the outcome unknown. It does not cancel a command
  that has already reached the owner.
  """
  def try_send_message(client, session, link_identity, encoded_message, options \\ []),
    do: publish(client, :immediate, session, link_identity, encoded_message, options)

  defp publish(client, mode, sid, link, raw, opts),
    do: GenServer.call(client, {:publish, mode, sid, link, raw, opts, System.monotonic_time()})

  @doc """
  Inspect new sends on an attached sender Link. Returns `{:ok, snapshot}`
  or `{:error, :unknown_sender}`. Ages and completion intervals are in
  microseconds. The window is advisory and reserves no capacity.
  """
  def publication_status(client, session, link),
    do: GenServer.call(client, {:publication_status, session, link})

  @doc """
  Resume one unsettled publication on a restored sender.

  After `{:restored, {:link, session, link}, result}` the observer receives
  `{:sender_recovery, session, link, %{resumable: tags, unknown: missing}}`.
  Call this function once per agreed tag, in any order, with its original
  complete encoded message. The client checks the saved SHA-256 digest
  and honors the peer's requested position, credit and limits. For a
  shared `Accepted` state on a durable Target, the resumed Transfer carries
  no message bytes. The new operation completes after the peer outcome
  and the final sender Disposition write. The interrupted operation is final.
  Missing tags have an unknown outcome. A new send may duplicate them.
  """
  def resume_message(client, session, link, tag, encoded_message, options \\ []),
    do:
      command(client, {:session, session, {:resume_message, link, tag, encoded_message, options}})

  @doc """
  Forget a completed persistent publication by its host-supplied recovery ID.
  An in-progress publication cannot be acknowledged.
  """
  def ack_publication(client, recovery_id),
    do: GenServer.call(client, {:ack_publication, recovery_id})

  def request(client, session, link_identity, slots, bytes),
    do: command(client, {:session, session, {:demand, link_identity, slots, bytes}})

  def settle(client, reference, outcome),
    do: GenServer.call(client, {:settle_delivery, reference, outcome})

  @doc "Suspend a quiescent Link on this Session. Reattach it with attach/5 before granting fresh credit."
  def suspend(client, session, link_identity),
    do: command(client, {:session, session, {:suspend, link_identity}})

  def detach(client, session, link_identity),
    do: command(client, {:session, session, {:detach, link_identity}})

  @doc """
  End a Session and restore its resumable receivers under a new, unused
  Session identity on the same Connection. The Session must contain only
  active resumable receivers and have no outstanding operations.

  The operation reports the old Session's End result. On success, inspect
  the observer's separate `{:restored, ...}` results for the new Session and
  its Links, then grant fresh credit. A retained in-memory first fragment
  allows a suffix replay. A process restart requests byte zero.
  A loss during End leaves the replacement identity in reconnect intent.
  """
  def replace_session(client, session, replacement),
    do: GenServer.call(client, {:replace_session, session, replacement})

  def end_session(client, session), do: command(client, {:end_session, session})
  def close(client), do: command(client, :close)
  def status(client), do: GenServer.call(client, :status)

  defp command(client, command), do: GenServer.call(client, {:command, command})
end
