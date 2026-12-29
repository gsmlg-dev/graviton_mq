defmodule GravitonMQ.AMQP10.SessionEngineTest do
  use ExUnit.Case, async: true

  alias GravitonMQ.AMQP10.{
    SessionEngine,
    SessionState,
    Link,
    Outcome,
    Value,
    DeliveryState,
    Serial
  }

  alias GravitonMQ.AMQP10.Codec.Performative
  alias GravitonMQ.AMQP10.Performative.{Begin, Attach, Flow, Transfer, Disposition, Detach}
  alias GravitonMQ.AMQP10.Terminus.{Source, Target}

  setup do
    assert Code.ensure_loaded?(SessionEngine)
    :ok
  end

  test "suspension unmaps handles while retaining a bounded identity and sender sequence" do
    {state, id} = attached(:sender, max_links: 1)
    {state, _} = live_delivery(state, id, :sender)

    assert {^state, [{:complete, :hold, {:error, :suspend_not_admitted}}]} =
             SessionEngine.step(state, {:command, :hold, {:suspend, id}}, ctx())

    {state, _} =
      SessionEngine.step(state, {:peer, disposition(0, %Outcome.Accepted{}, true), <<>>}, ctx())

    {state, effects} = SessionEngine.step(state, {:command, :hold, {:suspend, id}}, ctx())
    assert [{_, %Detach{closed: %Value{value: false}}, <<>>}] = emits(effects)
    state = acknowledge_all(state, effects)

    {state, effects} =
      SessionEngine.step(state, {:peer, %Detach{handle: Value.uint(9)}, <<>>}, ctx())

    assert {:complete, :hold, {:ok, id}} in effects
    assert {:link_event, {:suspended, id, :link_suspended}} in effects
    assert state.links_by_identity[id].phase == :suspended
    assert state.remote_handle_to_link == %{} and state.local_handle_to_link == %{}
    assert state.links_by_identity[id].credit == 0
    assert state.links_by_identity[id].delivery_count == 1
    assert state.deadlines == %{}

    assert {^state, [{:complete, :bad, {:error, :attach_not_admitted}}]} =
             SessionEngine.step(
               state,
               {:command, :bad, {:attach, id, [address: Value.string("other")]}},
               ctx()
             )

    {state, effects} =
      SessionEngine.step(
        state,
        {:command, :back, {:attach, id, [address: Value.string("q")]}},
        ctx()
      )

    assert [{_, %Attach{initial_delivery_count: %Value{value: 1}, unsettled: nil}, <<>>}] =
             emits(effects)

    {state, effects} = SessionEngine.step(state, {:peer, peer_attach(id, 3), <<>>}, ctx())
    assert {:complete, :back, {:ok, id}} in effects
    assert state.remote_handle_to_link == %{3 => id}
    assert state.links_by_identity[id].delivery_count == 1

    flow = %{peer_flow(3, 2, 100) | delivery_count: nil}
    {state, _} = SessionEngine.step(state, {:peer, flow, <<>>}, ctx())
    assert state.links_by_identity[id].credit == 2
  end

  test "an unsent reattachment timeout preserves suspended state and leaves a free handle" do
    {state, id} = attached(:sender, operation_timeout: 10, max_links: 1)

    {state, effects} =
      SessionEngine.step(state, {:peer, %Detach{handle: Value.uint(9)}, <<>>}, ctx())

    state = acknowledge_all(state, effects)
    attach = {:attach, id, [address: Value.string("q")]}

    {state, [{:deadline, key, token, 10}]} =
      SessionEngine.step(state, {:command, :retry, attach}, ctx(control_frames: 0))

    {state, effects} = SessionEngine.step(state, {:timeout, key, token}, ctx(now_ms: 10))
    assert {:complete, :retry, {:error, :timeout}} in effects
    assert emits(effects) == []
    assert state.links_by_identity[id].phase == :suspended
    assert state.local_handle_to_link == %{}
    {_, effects} = SessionEngine.step(state, {:command, :again, attach}, ctx(now_ms: 11))
    assert [{_, %Attach{unsettled: nil}, <<>>}] = emits(effects)
  end

  test "recovering by name and direction omits only the peer terminus and requires its return" do
    for role <- [:sender, :receiver] do
      {state, id} = attached(role)

      {state, effects} =
        SessionEngine.step(state, {:peer, %Detach{handle: Value.uint(9)}, <<>>}, ctx())

      state = acknowledge_all(state, effects)
      previous = state.links_by_identity[id]

      {pending, effects} =
        SessionEngine.step(state, {:command, :recover, {:recover_link, id}}, ctx())

      assert [{_, %Attach{unsettled: nil} = request, <<>>}] = emits(effects)
      remote = if role == :sender, do: :target, else: :source
      local = if role == :sender, do: :source, else: :target
      assert Map.fetch!(request, remote) == nil
      assert Map.fetch!(request, local).address == Map.fetch!(previous, local).address
      reply = peer_attach(id, 7)

      for refused <- [
            Map.put(reply, remote, nil),
            Map.update!(reply, remote, &%{&1 | address: Value.string("wrong")})
          ] do
        {_, effects} = SessionEngine.step(pending, {:peer, refused, <<>>}, ctx())
        assert {:complete, :recover, {:error, :unsupported_link}} in effects
      end

      {attached, effects} = SessionEngine.step(pending, {:peer, reply, <<>>}, ctx())
      assert {:complete, :recover, {:ok, id}} in effects
      assert attached.links_by_identity[id].remote_handle == 7
      assert attached.links_by_identity[id].credit == 0
    end
  end

  test "only a suspended matching identity can supply its authoritative missing terminus" do
    for role <- [:sender, :receiver] do
      {state, id} = attached(role)

      {state, effects} =
        SessionEngine.step(state, {:peer, %Detach{handle: Value.uint(9)}, <<>>}, ctx())

      state = acknowledge_all(state, effects)
      local = if role == :sender, do: :source, else: :target
      remote = if role == :sender, do: :target, else: :source
      request = Map.put(peer_attach(id, 5), local, nil)

      for invalid <- [
            %{request | name: Value.string("unknown")},
            Map.put(request, remote, nil),
            Map.put(peer_attach(id, 5), remote, nil)
          ] do
        {_, effects} = SessionEngine.step(state, {:peer, invalid, <<>>}, ctx())
        assert [{_, %Attach{source: nil, target: nil}, _}, {_, %Detach{}, _}] = emits(effects)
      end

      {next, effects} = SessionEngine.step(state, {:peer, request, <<>>}, ctx())
      assert [{_, %Attach{} = reply, <<>>}] = emits(effects)
      assert Map.fetch!(reply, local).address == Value.string("q")
      assert next.links_by_identity[id].phase == :attached
      assert {:link_event, {:attached, id}} in effects
    end
  end

  test "peer suspension clears receive reservations and rebinds only matching termini" do
    {state, id} = attached(:receiver)

    {state, _} =
      SessionEngine.step(state, {:command, :demand, {:demand, id, 1, 1_048_576}}, ctx())

    assert {^state, [{:complete, :hold, {:error, :suspend_not_admitted}}]} =
             SessionEngine.step(state, {:command, :hold, {:suspend, id}}, ctx())

    {state, effects} =
      SessionEngine.step(state, {:peer, %Detach{handle: Value.uint(9)}, <<>>}, ctx())

    assert [{_, %Detach{closed: %Value{value: false}}, _}] = emits(effects)
    assert state.incoming_reserved_slots == 0 and state.incoming_reserved_bytes == 0
    assert state.links_by_identity[id].phase == :suspended
    attach = peer_attach(id, 5)
    bad = %{attach | source: %{attach.source | address: Value.string("elsewhere")}}

    for pdu <- [
          bad,
          %{attach | unsettled: Value.map([])},
          %{attach | incomplete_unsettled: Value.boolean(true)}
        ] do
      {_, effects} = SessionEngine.step(state, {:peer, pdu, <<>>}, ctx())
      assert {:link_event, {:refused, id, :unsupported_link}} in effects
    end

    {state, effects} = SessionEngine.step(state, {:peer, attach, <<>>}, ctx())
    assert {:link_event, {:attached, id}} in effects
    assert state.links_by_identity[id].credit == 0
    assert state.remote_handle_to_link == %{5 => id}
  end

  test "suspension cannot convert a peer close or outstanding delivery into success" do
    {state, id} = attached(:receiver)
    {pending, _} = SessionEngine.step(state, {:command, :hold, {:suspend, id}}, ctx())

    {closed, effects} =
      SessionEngine.step(
        pending,
        {:peer, %Detach{handle: Value.uint(9), closed: Value.boolean(true)}, <<>>},
        ctx()
      )

    assert {:complete, :hold, {:error, :peer_closed_link}} in effects
    refute Map.has_key?(closed.links_by_identity, id)
    {busy, _} = live_delivery(state, id, :receiver)

    {closed, effects} =
      SessionEngine.step(busy, {:peer, %Detach{handle: Value.uint(9)}, <<>>}, ctx())

    assert [{_, %Detach{closed: %Value{value: true}}, _}] = emits(effects)
    assert {:link_event, {:detached, id, :link_detached}} in effects
    refute Map.has_key?(closed.links_by_identity, id)
  end

  test "new validates finite options and keeps caller identities and indexes" do
    assert {:ok, state} = SessionEngine.new(4, 2, incoming_window: 3, max_handle: 17)
    assert state.id == 4
    assert state.local_channel == 2
    assert state.incoming_window == 3
    assert state.links_by_identity == %{}

    for options <- [
          [max_links: 0],
          [max_message_bytes: :infinity],
          [incoming_window: 0x8000_0000],
          [unknown: 1],
          [max_incoming_bytes: 2, max_message_bytes: 3]
        ] do
      assert {:error, _} = SessionEngine.new(1, 0, options)
    end

    assert {:error, _} = SessionEngine.new(1, 65_536, [])
  end

  test "Begin waits for writer capacity and peer acknowledgement with negative monotonic time" do
    {:ok, state} = SessionEngine.new(4, 2, [])

    {state, effects} =
      SessionEngine.step(
        state,
        {:local_begin, :open},
        ctx(write_frames: 0, write_bytes: 0, control_frames: 0, control_bytes: 0, now_ms: -100)
      )

    assert emits(effects) == []
    refute complete?(effects, :open)
    {state, effects} = SessionEngine.step(state, :flush, ctx(now_ms: -99))
    assert [{receipt, %Begin{next_outgoing_id: %Value{value: 0}}, <<>>}] = emits(effects)
    {state, effects} = SessionEngine.step(state, {:write_result, receipt, :ok}, ctx(now_ms: -98))
    refute complete?(effects, :open)
    state = %{state | remote_channel: 19}
    {state, effects} = SessionEngine.step(state, {:peer_begin, peer_begin()}, ctx(now_ms: -97))
    assert {:complete, :open, {:ok, 4}} in effects
    assert state.next_incoming_id == 100
    assert state.remote_handle_max == 31
    assert SessionEngine.step(state, :flush, ctx(now_ms: -98)) == {state, []}
  end

  test "remote Begin emits a reply identifying its independent remote channel" do
    {:ok, state} = SessionEngine.new(7, 2, remote_channel: 19)
    {_state, effects} = SessionEngine.step(state, {:peer_begin, peer_begin()}, ctx())
    assert [{_, %Begin{remote_channel: %Value{type: :ushort, value: 19}}, <<>>}] = emits(effects)
  end

  test "sender attachment resolves different local and remote handles without copying links" do
    {state, _} = active()
    id = identity("s", :sender)

    {state, effects} =
      SessionEngine.step(
        state,
        {:command, :attach, {:attach, id, [address: Value.string("q")]}},
        ctx()
      )

    assert [{receipt, %Attach{handle: %Value{value: 0}, role: %Value{value: false}}, <<>>}] =
             emits(effects)

    {state, _} = SessionEngine.step(state, {:write_result, receipt, :ok}, ctx())
    {state, effects} = SessionEngine.step(state, {:peer, peer_attach(id, 9), <<>>}, ctx())
    assert {:complete, :attach, {:ok, id}} in effects
    assert state.local_handle_to_link == %{0 => id}
    assert state.remote_handle_to_link == %{9 => id}
    assert {:ok, link} = SessionState.fetch_incoming_link(state, 9)
    assert {:ok, ^link} = SessionState.fetch_outgoing_link(state, 0)
    assert Link.identity(link) == id
  end

  test "unsupported peer link receives Attach before Detach and is never exposed as attached" do
    {state, _} = active()
    pdu = %{peer_attach(identity("bad", :receiver), 8) | snd_settle_mode: Value.ubyte(1)}
    {_state, effects} = SessionEngine.step(state, {:peer, pdu, <<>>}, ctx())
    assert [{_, %Attach{}, <<>>}, {_, %Detach{error: error}, <<>>}] = emits(effects)
    assert error.condition == Value.symbol("amqp:not-implemented")
    refute Enum.any?(effects, &match?({:link_event, {:attached, _}}, &1))
  end

  test "unknown described Source and Target are refused before terminus normalization" do
    extension =
      Value.described(
        Value.symbol("example:terminus"),
        Value.map([{Value.null(), Value.boolean(true)}])
      )

    for role <- [:sender, :receiver], field <- [:source, :target], policy <- [:auto, :defer] do
      {state, _} = active(peer_attach_policy: policy)
      id = identity("extension", role)
      pdu = Map.put(peer_attach(id, 9), field, extension)
      {:ok, wire} = Performative.encode(pdu)
      {:ok, decoded, <<>>} = Performative.decode(wire)
      assert Map.fetch!(decoded, field) == extension
      {state, effects} = SessionEngine.step(state, {:peer, decoded, <<>>}, ctx())
      assert state.phase == :active

      assert [{_, %Attach{source: nil, target: nil}, <<>>}, {_, %Detach{error: error}, <<>>}] =
               emits(effects)

      assert error.condition == Value.symbol("amqp:not-implemented")
      refute Enum.any?(effects, &match?({:link_event, {:attached, _}}, &1))
      refute Enum.any?(effects, &match?({:link_event, {:attach_requested, _, _, _}}, &1))

      {state, _} = active(peer_attach_policy: policy)
      blocked = ctx(write_frames: 0, write_bytes: 0, control_frames: 0, control_bytes: 0)
      {state, effects} = SessionEngine.step(state, {:peer, decoded, <<>>}, blocked)
      assert emits(effects) == []

      {state, effects} =
        SessionEngine.step(
          state,
          {:peer, %Detach{handle: Value.uint(9), closed: Value.boolean(true)}, <<>>},
          ctx()
        )

      assert state.phase == :active

      # The pending Attach still needs a response, followed by the peer's close acknowledgment.
      assert [
               {_, %Attach{source: nil, target: nil, handle: %Value{value: 0}}, <<>>},
               {_, %Detach{handle: %Value{value: 0}, closed: %Value{value: true}, error: nil},
                <<>>}
             ] = emits(effects)

      assert state.links_by_identity == %{}
      assert state.local_handle_to_link == %{}
      assert state.remote_handle_to_link == %{}
      refute Enum.any?(effects, &match?({:link_event, {:attached, _}}, &1))
      refute Enum.any?(effects, &match?({:link_event, {:attach_requested, _, _, _}}, &1))
    end
  end

  test "peer attachment becomes observable only when its bounded response is emitted" do
    for role <- [:sender, :receiver] do
      {state, _} = active()
      id = identity("peer", role)
      blocked = ctx(write_frames: 0, write_bytes: 0, control_frames: 0, control_bytes: 0)
      {state, effects} = SessionEngine.step(state, {:peer, peer_attach(id, 9), <<>>}, blocked)
      assert emits(effects) == []
      refute {:link_event, {:attached, id}} in effects
      assert state.links_by_identity[id].phase == :attach_pending

      {state, effects} = SessionEngine.step(state, :flush, ctx(control_frames: 1))
      assert [{receipt, %Attach{}, <<>>}] = emits(effects)
      assert {:link_event, {:attached, id}} in effects
      assert state.links_by_identity[id].phase == :attached

      assert Enum.find_index(effects, &match?({:emit, _, _, _}, &1)) <
               Enum.find_index(effects, &(&1 == {:link_event, {:attached, id}}))

      {state, effects} = SessionEngine.step(state, {:write_result, receipt, :ok}, ctx())
      refute {:link_event, {:attached, id}} in effects
      {_, effects} = SessionEngine.step(state, :flush, ctx())
      refute {:link_event, {:attached, id}} in effects
    end
  end

  test "queued sends need credit and per-frame windows and fragment lazily within writer bounds" do
    {state, id} =
      attached(:sender,
        max_outgoing_bytes: 4096,
        max_message_bytes: 2048,
        max_incoming_bytes: 4096
      )

    raw = :binary.copy(<<17>>, 1200)
    {state, effects} = SessionEngine.step(state, {:command, :send, {:send, id, raw, []}}, ctx())
    assert emits(effects) == []

    {state, effects} =
      SessionEngine.step(
        state,
        {:peer, peer_flow(9, 1, 1), <<>>},
        ctx(write_frames: 8, max_frame_size: 512)
      )

    assert [
             {receipt,
              %Transfer{delivery_id: %Value{value: 0}, more: %Value{value: true}} = transfer,
              chunk}
           ] = data_emits(effects)

    assert byte_size(chunk) < 512
    {:ok, encoded} = Performative.encode(transfer)
    assert 8 + byte_size(encoded) + byte_size(chunk) <= 512
    assert state.next_outgoing_id == 1
    assert state.links_by_identity[id].credit == 0

    {state, effects} =
      SessionEngine.step(state, {:write_result, receipt, :ok}, ctx(max_frame_size: 512))

    assert data_emits(effects) == []

    {state, effects} =
      SessionEngine.step(
        state,
        {:peer, %{peer_flow(9, 1, 10) | next_incoming_id: Value.uint(1)}, <<>>},
        ctx(write_frames: 1, max_frame_size: 512)
      )

    assert [{_, %Transfer{delivery_id: nil}, _}] = data_emits(effects)
    assert state.next_outgoing_id == 2
  end

  test "socket acceptance and Received progress do not complete publication; terminal settlement does" do
    {state, id} = attached(:sender)
    {state, _} = SessionEngine.step(state, {:peer, peer_flow(9, 2, 10), <<>>}, ctx())

    {state, effects} =
      SessionEngine.step(state, {:command, :send, {:send, id, <<1, 2, 3>>, []}}, ctx())

    [{receipt, _, _}] = data_emits(effects)
    {state, effects} = SessionEngine.step(state, {:write_result, receipt, :ok}, ctx())
    refute complete?(effects, :send)

    progress =
      struct!(DeliveryState.Received,
        section_number: Value.uint(0),
        section_offset: Value.ulong(1)
      )

    {state, effects} =
      SessionEngine.step(state, {:peer, disposition(0, progress, false), <<>>}, ctx())

    refute complete?(effects, :send)

    {state, effects} =
      SessionEngine.step(state, {:peer, disposition(0, %Outcome.Accepted{}, false), <<>>}, ctx())

    refute complete?(effects, :send)

    {state, effects} =
      SessionEngine.step(state, {:peer, disposition(0, %Outcome.Accepted{}, true), <<>>}, ctx())

    assert {:complete, :send, {:ok, %Outcome.Accepted{}}} in effects
    assert state.outgoing_by_id == %{}
    assert state.outgoing_bytes == 0
  end

  test "sender capacity distinguishes a temporary writer budget from the message limit" do
    {state, id} = attached(:sender, max_fragments: 2, max_message_bytes: 1024)
    {state, _} = SessionEngine.step(state, {:peer, peer_flow(9, 1, 10), <<>>}, ctx())
    context = ctx(max_frame_size: 512, max_data_frame_bytes: 512)

    assert %{messages: 1, bytes: temporary, max_message_bytes: maximum} =
             SessionEngine.send_capacity(state, id, %{context | write_bytes: 200})

    assert temporary < 708
    assert maximum >= 708

    assert %{messages: 1, bytes: restored, max_message_bytes: ^maximum} =
             SessionEngine.send_capacity(state, id, context)

    assert restored >= 708
    assert restored == maximum

    # Another Link's unsettled send also consumes only transient Session memory.
    occupied = %{state | outgoing_bytes: state.options.max_outgoing_bytes - 100}

    assert %{messages: 1, bytes: 100, max_message_bytes: ^maximum} =
             SessionEngine.send_capacity(occupied, id, context)
  end

  test "writer leftovers do not exhaust the remaining fragment allowance" do
    {state, id} = attached(:sender, max_fragments: 2, max_message_bytes: 1024)
    context = ctx(max_frame_size: 512, max_data_frame_bytes: 600, write_bytes: 600)
    {state, _} = SessionEngine.step(state, {:peer, peer_flow(9, 1, 10), <<>>}, context)
    raw = :binary.copy("x", 708)
    {state, effects} = SessionEngine.step(state, {:command, :send, {:send, id, raw, []}}, context)
    assert [{receipt, %Transfer{more: %Value{value: true}}, first}] = data_emits(effects)

    {state, effects} = SessionEngine.step(state, {:write_result, receipt, :ok}, context)
    assert [{_, %Transfer{more: %Value{value: false}}, last}] = data_emits(effects)
    assert first <> last == raw
    assert state.phase == :active
  end

  test "permanent sender capacity survives delivery ID constructor boundaries" do
    {state, id} = attached(:sender, max_fragments: 2, max_message_bytes: 1024)
    context = ctx(max_frame_size: 512, max_data_frame_bytes: 512)
    {state, _} = SessionEngine.step(state, {:peer, peer_flow(9, 1, 10), <<>>}, context)

    limits =
      for next <- [0, 1, 255, 256, 0xFFFF_FFFF] do
        capacity = SessionEngine.send_capacity(%{state | next_delivery_id: next}, id, context)
        assert capacity.bytes == capacity.max_message_bytes
        capacity.max_message_bytes
      end

    assert Enum.uniq(limits) == [975]
  end

  test "a send above the permanent fragment allowance fails without waiting for capacity" do
    {state, id} = attached(:sender, max_fragments: 2, max_message_bytes: 1024)
    context = ctx(max_frame_size: 512, max_data_frame_bytes: 600, write_bytes: 600)
    {state, _} = SessionEngine.step(state, {:peer, peer_flow(9, 1, 10), <<>>}, context)

    {state, effects} =
      SessionEngine.step(
        state,
        {:command, :send, {:send, id, :binary.copy("x", 1024), []}},
        context
      )

    assert state.phase == :closed
    assert {:complete, :send, {:error, :transfer_limit}} in effects
    assert data_emits(effects) == []
  end

  test "receiver reserves worst-case slots and bytes before granting credit and assembles opaque fragments" do
    {state, id} =
      attached(:receiver,
        max_message_bytes: 16,
        max_incoming_bytes: 32,
        max_incoming_deliveries: 2
      )

    {state, effects} = SessionEngine.step(state, {:command, :demand, {:demand, id, 2, 32}}, ctx())
    assert {:complete, :demand, {:ok, 2}} in effects

    assert Enum.any?(emits(effects), fn {_, pdu, _} ->
             match?(%Flow{link_credit: %Value{value: 2}}, pdu)
           end)

    assert state.incoming_reserved_bytes == 32

    {state, effects} =
      SessionEngine.step(state, {:peer, transfer(9, 100, "a", true), <<1, 2>>}, ctx())

    refute Enum.any?(effects, &match?({:delivery, _, _, _, _}, &1))

    {state, effects} =
      SessionEngine.step(state, {:peer, %Transfer{handle: Value.uint(9)}, <<3, 4>>}, ctx())

    assert [{:delivery, ^id, token, <<1, 2, 3, 4>>, %{message_format: 0}}] = deliveries(effects)
    assert state.links_by_identity[id].partial == nil
    assert state.incoming_bytes == 4

    {state, effects} =
      SessionEngine.step(state, {:command, :settle, {:settle, token, %Outcome.Released{}}}, ctx())

    assert [
             {receipt,
              %Disposition{
                role: %Value{value: true},
                settled: %Value{value: true},
                state: %Outcome.Released{}
              }, <<>>}
           ] = Enum.filter(emits(effects), fn {_, p, _} -> is_struct(p, Disposition) end)

    {state, effects} = SessionEngine.step(state, {:write_result, receipt, :ok}, ctx())
    assert {:complete, :settle, {:ok, %Outcome.Released{}}} in effects
    assert state.incoming_bytes == 0
    assert state.incoming_reserved_bytes == 16
  end

  test "abort wins over more and ignores payload while releasing its reservation" do
    {state, id} = attached(:receiver, max_message_bytes: 8, max_incoming_bytes: 8)
    {state, _} = SessionEngine.step(state, {:command, :demand, {:demand, id, 1, 8}}, ctx())
    {state, _} = SessionEngine.step(state, {:peer, transfer(9, 5, "a", true), <<1, 2>>}, ctx())

    abort = %Transfer{
      handle: Value.uint(9),
      aborted: Value.boolean(true),
      more: Value.boolean(true),
      settled: Value.boolean(true)
    }

    {state, effects} = SessionEngine.step(state, {:peer, abort, :binary.copy(<<3>>, 100)}, ctx())
    assert deliveries(effects) == []
    assert state.incoming_by_id == %{}
    assert state.incoming_bytes == 0
    assert state.incoming_reserved_bytes == 0
    assert state.links_by_identity[id].partial == nil
  end

  test "disposition ranges iterate the bounded live ledger across uint wrap" do
    {state, id} = attached(:sender, initial_delivery_id: 0xFFFF_FFFF)
    {state, _} = SessionEngine.step(state, {:peer, peer_flow(9, 2, 10), <<>>}, ctx())
    {state, _} = SessionEngine.step(state, {:command, :a, {:send, id, <<1>>, []}}, ctx())
    {state, _} = SessionEngine.step(state, {:command, :b, {:send, id, <<2>>, []}}, ctx())

    pdu = %{
      disposition(0xFFFF_FFFF, %Outcome.Modified{delivery_failed?: true}, true)
      | last: Value.uint(0)
    }

    {state, effects} = SessionEngine.step(state, {:peer, pdu, <<>>}, ctx())
    assert {:complete, :a, {:ok, %Outcome.Modified{delivery_failed?: true}}} in effects
    assert {:complete, :b, {:ok, %Outcome.Modified{delivery_failed?: true}}} in effects
    assert state.outgoing_by_id == %{}

    {_state, effects} =
      SessionEngine.step(
        state,
        {:peer, %{pdu | first: Value.uint(0), last: Value.uint(0x8000_0000)}, <<>>},
        ctx()
      )

    assert {:session_error, :ambiguous_disposition_range} in effects
  end

  test "loss distinguishes never-emitted, possibly-sent and known terminal outcomes" do
    {state, id} = attached(:sender)
    {unsent, _} = SessionEngine.step(state, {:command, :unsent, {:send, id, <<1>>, []}}, ctx())
    {_state, effects} = SessionEngine.step(unsent, {:transport_down, :lost}, ctx())
    assert {:complete, :unsent, {:error, :lost}} in effects
    {state, _} = SessionEngine.step(state, {:peer, peer_flow(9, 2, 10), <<>>}, ctx())
    {sent, _} = SessionEngine.step(state, {:command, :sent, {:send, id, <<1>>, []}}, ctx())
    {_state, effects} = SessionEngine.step(sent, {:transport_down, :lost}, ctx())
    assert {:complete, :sent, {:unknown, :lost}} in effects

    {known, _} =
      SessionEngine.step(sent, {:peer, disposition(0, %Outcome.Rejected{}, false), <<>>}, ctx())

    {closed, effects} = SessionEngine.step(known, {:transport_down, :lost}, ctx())
    assert {:complete, :sent, {:error, {:outcome_known, %Outcome.Rejected{}, :lost}}} in effects
    assert SessionEngine.step(closed, :flush, ctx()) == {closed, []}
  end

  test "drain consumes unused sender credit and echo responses never request another echo" do
    {state, id} = attached(:sender)
    flow = %{peer_flow(9, 7, 10) | drain: Value.boolean(true), echo: Value.boolean(true)}
    {state, effects} = SessionEngine.step(state, {:peer, flow, <<>>}, ctx())
    assert state.links_by_identity[id].delivery_count == 7
    assert state.links_by_identity[id].credit == 0

    assert [
             {_,
              %Flow{
                delivery_count: %Value{value: 7},
                drain: %Value{value: true},
                echo: %Value{value: false}
              }, <<>>}
           ] = emits(effects)
  end

  test "broker tracks returned publisher credit separately from an aborted fragment" do
    {broker, id} = attached(:receiver, peer_attach_policy: :defer, max_message_bytes: 16)
    {broker, _} = SessionEngine.step(broker, {:command, :request, {:demand, id, 3, 48}}, ctx())
    {broker, _} = SessionEngine.step(broker, {:peer, transfer(9, 7, "tag", true), "a"}, ctx())
    drain = %{peer_flow(9, 0, 100) | drain: Value.boolean(true), delivery_count: Value.uint(3)}

    {broker, events} = SessionEngine.step(broker, {:peer, drain, <<>>}, ctx())
    assert events == [{:link_event, {:publication_drained, id, 2}}]
    assert broker.incoming_reserved_slots == 1
    assert broker.incoming_reserved_bytes == 16
    assert broker.links_by_identity[id].credit == 0
    assert {^broker, []} = SessionEngine.step(broker, {:peer, drain, <<>>}, ctx())

    abort = %Transfer{handle: Value.uint(9), aborted: Value.boolean(true)}
    {broker, events} = SessionEngine.step(broker, {:peer, abort, <<>>}, ctx())
    assert [{:aborted, id, 7}] == for({:link_event, event} <- events, do: event)
    assert broker.incoming_reserved_slots == 0
    assert broker.incoming_reserved_bytes == 0
  end

  test "ordinary client drains release reservations without broker notifications" do
    {client, id} = attached(:receiver)

    {client, _} =
      SessionEngine.step(client, {:command, :request, {:demand, id, 1, 1_048_576}}, ctx())

    drain = %{peer_flow(9, 0, 100) | drain: Value.boolean(true), delivery_count: Value.uint(1)}
    {client, []} = SessionEngine.step(client, {:peer, drain, <<>>}, ctx())
    assert client.incoming_reserved_slots == 0
    assert client.incoming_reserved_bytes == 0
    assert client.links_by_identity[id].credit == 0
  end

  test "broker drain waits for owner exhaustion and fences superseded confirmations" do
    {state, id} = attached(:sender, peer_attach_policy: :defer)
    flow = %{peer_flow(9, 3, 10) | drain: Value.boolean(true)}
    {state, effects} = SessionEngine.step(state, {:peer, flow, <<>>}, ctx())
    assert state.links_by_identity[id].credit == 3
    assert emits(effects) == []
    assert %{messages: 1, drain_token: token} = SessionEngine.send_capacity(state, id, ctx())

    {state, _} = SessionEngine.step(state, {:peer, flow, <<>>}, ctx())

    {state, effects} =
      SessionEngine.step(state, {:command, :stale, {:drain_exhausted, id, token}}, ctx())

    assert {:complete, :stale, {:ok, :stale}} in effects
    assert state.links_by_identity[id].credit == 3
    assert %{drain_token: current} = SessionEngine.send_capacity(state, id, ctx())
    refute current == token

    {state, _} = SessionEngine.step(state, {:command, :send, {:send, id, <<1>>, []}}, ctx())
    assert state.links_by_identity[id].credit == 2
    assert state.links_by_identity[id].delivery_count == 1

    {state, effects} =
      SessionEngine.step(state, {:command, :empty, {:drain_exhausted, id, current}}, ctx())

    assert state.links_by_identity[id].credit == 0

    assert [{_, %Flow{delivery_count: %Value{value: 3}, link_credit: %Value{value: 0}}, <<>>}] =
             emits(effects)

    assert {:complete, :empty, {:ok, :drained}} in effects
  end

  test "Flow synchronizes incoming transfer IDs and preserves outgoing windows across wrap" do
    {state, id} = attached(:sender, initial_outgoing_id: 0xFFFF_FFFF)

    flow = %{
      peer_flow(9, 2, 0)
      | next_incoming_id: Value.uint(0xFFFF_FFFF),
        next_outgoing_id: Value.uint(0xFFFF_FFFF)
    }

    {state, _} = SessionEngine.step(state, {:peer, flow, <<>>}, ctx())
    assert state.phase == :active
    assert state.next_incoming_id == 0xFFFF_FFFF
    {state, effects} = SessionEngine.step(state, {:command, :send, {:send, id, <<1>>, []}}, ctx())
    assert data_emits(effects) == []
    flow = %{flow | incoming_window: Value.uint(1), next_outgoing_id: Value.uint(0)}
    {state, effects} = SessionEngine.step(state, {:peer, flow, <<>>}, ctx())
    assert state.next_incoming_id == 0
    assert state.next_outgoing_id == 0
    assert [{_, %Transfer{}, <<1>>}] = data_emits(effects)

    {state, _} =
      SessionEngine.step(state, {:peer, %{flow | next_incoming_id: Value.uint(0)}, <<>>}, ctx())

    assert state.remote_next_incoming_id == 0

    {_state, effects} =
      SessionEngine.step(
        state,
        {:peer, %{flow | next_incoming_id: Value.uint(0x8000_0000)}, <<>>},
        ctx()
      )

    assert {:session_error, :invalid_flow} in effects
  end

  test "Flow acknowledgements stay valid beyond half the serial range with full uint windows" do
    {state, _id} = attached(:sender)

    # Model a peer that advertised a 0xFFFFFFFF incoming window and has not yet
    # acknowledged more than 2^31 transfers.
    state = %{
      state
      | remote_next_incoming_id: 0,
        next_outgoing_id: 0x8000_0010,
        remote_incoming_window: 0xFFFF_FFFF
    }

    flow = %{
      peer_flow(9, 1, 0xFFFF_FFFF)
      | next_incoming_id: Value.uint(0x8000_0000),
        outgoing_window: Value.uint(0xFFFF_FFFF)
    }

    {state, effects} = SessionEngine.step(state, {:peer, flow, <<>>}, ctx())
    refute {:session_error, :invalid_flow} in effects
    assert state.phase == :active
    assert state.remote_next_incoming_id == 0x8000_0000
    assert state.remote_incoming_window == 0xFFFF_FFFF

    # An acknowledgement beyond next-outgoing-id remains invalid.
    {_closed, effects} =
      SessionEngine.step(
        state,
        {:peer, %{flow | next_incoming_id: Value.uint(0x8000_0011)}, <<>>},
        ctx()
      )

    assert {:session_error, :invalid_flow} in effects
  end

  test "peer terminus replies advertise supported outcomes without echoing extension capabilities" do
    {state, _} = active()
    pdu = peer_attach(identity("negotiated", :sender), 9)

    pdu = %{
      pdu
      | source: %{pdu.source | capabilities: Value.symbol("unknown-source")},
        target: %{pdu.target | capabilities: Value.symbol("unknown-target")}
    }

    {_state, effects} = SessionEngine.step(state, {:peer, pdu, <<>>}, ctx())
    assert [{_, %Attach{source: source, target: target}, <<>>}] = emits(effects)
    assert source.capabilities == nil
    assert target.capabilities == nil
    assert source.expiry_policy == Value.symbol("session-end")
    assert target.expiry_policy == Value.symbol("session-end")

    assert source.outcomes ==
             Value.array(
               :symbol,
               Enum.map(
                 [
                   "amqp:accepted:list",
                   "amqp:rejected:list",
                   "amqp:released:list",
                   "amqp:modified:list"
                 ],
                 &Value.symbol/1
               )
             )
  end

  test "null and empty Source outcomes preserve sender authority for both Attach initiators" do
    for role <- [:sender, :receiver],
        initiator <- [:host, :peer],
        outcomes <- [nil, Value.array(:symbol, [])] do
      {state, _} = active()
      id = identity("source-authority", role)

      state =
        if initiator == :host do
          {state, effects} =
            SessionEngine.step(
              state,
              {:command, :attach, {:attach, id, [address: Value.string("q")]}},
              ctx()
            )

          [{receipt, %Attach{source: requested}, <<>>}] = emits(effects)
          assert requested.outcomes == all_outcomes()
          {state, _} = SessionEngine.step(state, {:write_result, receipt, :ok}, ctx())
          state
        else
          state
        end

      pdu = peer_attach(id, 9)
      pdu = %{pdu | source: %{pdu.source | outcomes: outcomes}}
      {state, effects} = SessionEngine.step(state, {:peer, pdu, <<>>}, ctx())

      expected =
        if role == :sender,
          do: all_outcomes(),
          else: Value.array(:symbol, [Value.symbol("amqp:accepted:list")])

      assert state.links_by_identity[id].source.outcomes == expected

      state =
        if initiator == :peer do
          [{receipt, %Attach{source: chosen}, <<>>}] = emits(effects)
          assert chosen.outcomes == expected
          {state, _} = SessionEngine.step(state, {:write_result, receipt, :ok}, ctx())
          state
        else
          state
        end

      if role == :sender do
        {state, _} = SessionEngine.step(state, {:peer, peer_flow(9, 1, 10), <<>>}, ctx())
        {state, _} = SessionEngine.step(state, {:command, :send, {:send, id, <<1>>, []}}, ctx())

        {_state, effects} =
          SessionEngine.step(
            state,
            {:peer, disposition(0, %Outcome.Released{}, true), <<>>},
            ctx()
          )

        assert {:complete, :send, {:ok, %Outcome.Released{}}} in effects
      else
        {state, _} =
          SessionEngine.step(state, {:command, :demand, {:demand, id, 1, 1_048_576}}, ctx())

        {state, effects} =
          SessionEngine.step(state, {:peer, transfer(9, 5, "tag", false), <<1>>}, ctx())

        [{:delivery, ^id, token, <<1>>, _}] = deliveries(effects)

        {state, effects} =
          SessionEngine.step(
            state,
            {:command, :release, {:settle, token, %Outcome.Released{}}},
            ctx()
          )

        assert {:complete, :release, {:error, :settlement_not_admitted}} in effects

        {_state, effects} =
          SessionEngine.step(
            state,
            {:command, :accept, {:settle, token, %Outcome.Accepted{}}},
            ctx()
          )

        assert [{_, %Disposition{state: %Outcome.Accepted{}}, <<>>}] = emits(effects)
      end
    end
  end

  test "unsupported expiry and outcome requests are refused rather than echoed" do
    for change <- [
          fn pdu -> %{pdu | source: %{pdu.source | expiry_policy: Value.symbol("never")}} end,
          fn pdu ->
            %{pdu | target: %{pdu.target | expiry_policy: Value.symbol("connection-close")}}
          end,
          fn pdu ->
            %{pdu | source: %{pdu.source | outcomes: Value.symbol("custom:outcome:list")}}
          end
        ] do
      {state, _} = active()
      pdu = change.(peer_attach(identity("unsupported", :sender), 9))
      {_state, effects} = SessionEngine.step(state, {:peer, pdu, <<>>}, ctx())
      assert [{_, %Attach{source: nil, target: nil}, <<>>}, {_, %Detach{}, <<>>}] = emits(effects)
    end
  end

  test "a peer cannot choose an outcome excluded by the negotiated Source" do
    {state, _} = active()
    id = identity("accepted-only", :sender)
    pdu = peer_attach(id, 9)
    pdu = %{pdu | source: %{pdu.source | outcomes: Value.symbol("amqp:accepted:list")}}
    {state, _} = SessionEngine.step(state, {:peer, pdu, <<>>}, ctx())
    {state, _} = SessionEngine.step(state, {:peer, peer_flow(9, 1, 10), <<>>}, ctx())
    {state, _} = SessionEngine.step(state, {:command, :send, {:send, id, <<1>>, []}}, ctx())

    {_state, effects} =
      SessionEngine.step(state, {:peer, disposition(0, %Outcome.Released{}, true), <<>>}, ctx())

    assert {:session_error, :invalid_disposition} in effects
  end

  test "our receiver respects the Source outcomes returned in an Attach reply" do
    {state, _} = active()
    id = identity("accepted-only", :receiver)

    {state, effects} =
      SessionEngine.step(
        state,
        {:command, :attach, {:attach, id, [address: Value.string("q")]}},
        ctx()
      )

    [{receipt, _, _}] = emits(effects)
    {state, _} = SessionEngine.step(state, {:write_result, receipt, :ok}, ctx())
    pdu = peer_attach(id, 9)
    pdu = %{pdu | source: %{pdu.source | outcomes: Value.symbol("amqp:accepted:list")}}
    {state, _} = SessionEngine.step(state, {:peer, pdu, <<>>}, ctx())

    {state, _} =
      SessionEngine.step(state, {:command, :demand, {:demand, id, 1, 1_048_576}}, ctx())

    {state, effects} =
      SessionEngine.step(state, {:peer, transfer(9, 5, "tag", false), <<1>>}, ctx())

    [{:delivery, ^id, token, <<1>>, _}] =
      Enum.filter(effects, &match?({:delivery, _, _, _, _}, &1))

    {state, effects} =
      SessionEngine.step(
        state,
        {:command, :release, {:settle, token, %Outcome.Released{}}},
        ctx()
      )

    assert {:complete, :release, {:error, :settlement_not_admitted}} in effects

    {_state, effects} =
      SessionEngine.step(state, {:command, :accept, {:settle, token, %Outcome.Accepted{}}}, ctx())

    assert [{_, %Disposition{state: %Outcome.Accepted{}}, <<>>}] = emits(effects)
  end

  test "early terminal settlement aborts remaining fragments and completes its authoritative outcome" do
    {state, id} = attached(:sender, max_message_bytes: 2048)
    {state, _} = SessionEngine.step(state, {:peer, peer_flow(9, 1, 10), <<>>}, ctx())

    {state, _} =
      SessionEngine.step(
        state,
        {:command, :send, {:send, id, :binary.copy(<<1>>, 1200), []}},
        ctx(write_frames: 1, max_frame_size: 512)
      )

    {state, effects} =
      SessionEngine.step(
        state,
        {:peer, disposition(0, %Outcome.Rejected{}, true), <<>>},
        ctx(write_frames: 1, max_frame_size: 512)
      )

    assert [{_, %Transfer{aborted: %Value{value: true}}, <<>>}] = data_emits(effects)
    assert {:complete, :send, {:ok, %Outcome.Rejected{}}} in effects
    assert state.outgoing_by_id == %{}
  end

  for progress <- [:none, :prior_received, :settled_received] do
    @progress progress
    test "receiver settlement without an outcome is unknown and preserves exact IDs (#{@progress})" do
      {state, id} = attached(:sender)
      {state, _} = SessionEngine.step(state, {:peer, peer_flow(9, 2, 10), <<>>}, ctx())
      {state, _} = SessionEngine.step(state, {:command, :first, {:send, id, <<1>>, []}}, ctx())
      {state, _} = SessionEngine.step(state, {:command, :second, {:send, id, <<2>>, []}}, ctx())

      received = %DeliveryState.Received{
        section_number: Value.uint(0),
        section_offset: Value.ulong(1)
      }

      {state, _} =
        if @progress == :prior_received,
          do: SessionEngine.step(state, {:peer, disposition(0, received, false), <<>>}, ctx()),
          else: {state, []}

      remote_state = if @progress == :settled_received, do: received

      {state, effects} =
        SessionEngine.step(state, {:peer, disposition(0, remote_state, true), <<>>}, ctx())

      assert state.phase == :active
      assert {:complete, :first, {:unknown, :receiver_settled_without_outcome}} in effects
      refute complete?(effects, :second)
      refute Enum.any?(effects, &match?({:session_error, _}, &1))
      assert Map.keys(state.outgoing_by_id) == [1]
      assert state.outgoing_bytes == 1
      assert map_size(state.writes) <= state.options.max_writes

      {state, effects} =
        SessionEngine.step(state, {:peer, disposition(0, nil, true), <<>>}, ctx())

      refute complete?(effects, :first)

      {state, effects} =
        SessionEngine.step(state, {:peer, disposition(1, %Outcome.Accepted{}, true), <<>>}, ctx())

      assert {:complete, :second, {:ok, %Outcome.Accepted{}}} in effects
      assert state.outgoing_by_id == %{}
      assert state.outgoing_bytes == 0
      assert state.phase == :active
    end
  end

  test "early receiver settlement without an outcome waits for a bounded abort and completes unknown once" do
    {state, id} = attached(:sender, max_message_bytes: 2048)
    {state, _} = SessionEngine.step(state, {:peer, peer_flow(9, 1, 10), <<>>}, ctx())

    {state, effects} =
      SessionEngine.step(
        state,
        {:command, :send, {:send, id, :binary.copy(<<1>>, 1200), []}},
        ctx(write_frames: 1, max_frame_size: 512)
      )

    [{first_receipt, %Transfer{more: %Value{value: true}}, _}] = data_emits(effects)

    blocked =
      ctx(
        write_frames: 0,
        write_bytes: 0,
        control_frames: 0,
        control_bytes: 0,
        max_frame_size: 512
      )

    {state, effects} =
      SessionEngine.step(state, {:peer, disposition(0, nil, true), <<>>}, blocked)

    assert state.phase == :active
    refute complete?(effects, :send)
    assert state.outgoing_by_id[0].settled
    assert state.outgoing_bytes == 1200

    {state, effects} =
      SessionEngine.step(state, :flush, ctx(write_frames: 1, max_frame_size: 512))

    [{abort_receipt, %Transfer{aborted: %Value{value: true}, more: %Value{value: false}}, <<>>}] =
      data_emits(effects)

    assert {:complete, :send, {:unknown, :receiver_settled_without_outcome}} in effects
    assert state.outgoing_by_id == %{}
    assert state.outgoing_bytes == 0
    assert state.phase == :active
    {state, effects} = SessionEngine.step(state, {:write_result, first_receipt, :ok}, ctx())
    refute complete?(effects, :send)
    {state, effects} = SessionEngine.step(state, {:write_result, abort_receipt, :ok}, ctx())
    refute complete?(effects, :send)
    assert state.phase == :active
  end

  test "partial assembly deadline is absolute, fenced and bounded by Link teardown" do
    {state, id} = attached(:receiver, operation_timeout: 10, max_message_bytes: 8)
    {state, _} = SessionEngine.step(state, {:command, :demand, {:demand, id, 1, 8}}, ctx())
    {state, effects} = SessionEngine.step(state, {:peer, transfer(9, 5, "a", true), <<1>>}, ctx())

    assert [{:deadline, key, token, 10}] =
             Enum.filter(effects, &match?({:deadline, {:partial, _}, _, _}, &1))

    {state, effects} = SessionEngine.step(state, {:timeout, key, :stale}, ctx(now_ms: 10))
    assert emits(effects) == []
    {state, effects} = SessionEngine.step(state, {:timeout, key, token}, ctx(now_ms: 10))
    assert state.phase == :active
    assert state.incoming_reserved_bytes == 0
    assert state.incoming_by_id == %{}
    assert Enum.any?(emits(effects), fn {_, pdu, _} -> is_struct(pdu, Detach) end)

    assert [{:deadline, close_key, close_token, 20}] =
             Enum.filter(effects, &match?({:deadline, {:link, _}, _, _}, &1))

    {state, effects} =
      SessionEngine.step(state, {:timeout, close_key, close_token}, ctx(now_ms: 20))

    assert state.phase == :closed
    assert {:session_error, :link_close_timeout} in effects
  end

  test "oversized receive refuses its Link and frees reserved resources while Session survives" do
    {state, id} = attached(:receiver, max_message_bytes: 4, max_incoming_bytes: 8)
    {state, _} = SessionEngine.step(state, {:command, :demand, {:demand, id, 2, 8}}, ctx())

    {state, effects} =
      SessionEngine.step(state, {:peer, transfer(9, 5, "a", false), <<1, 2, 3, 4, 5>>}, ctx())

    assert state.phase == :active
    assert state.incoming_reserved_bytes == 0
    assert state.incoming_bytes == 0

    assert [{_, %Detach{error: error}, <<>>}] =
             Enum.filter(emits(effects), fn {_, pdu, _} -> is_struct(pdu, Detach) end)

    assert error.condition == Value.symbol("amqp:link:message-size-exceeded")
  end

  test "expired unsent Attach never emits and late peer Detach cancels stale controls" do
    {state, _} = active(operation_timeout: 10)
    id = identity("waiting", :sender)

    {state, effects} =
      SessionEngine.step(
        state,
        {:command, :attach, {:attach, id, [address: Value.string("q")]}},
        ctx(control_frames: 0)
      )

    [{:deadline, key, token, 10}] = effects
    {state, effects} = SessionEngine.step(state, {:timeout, key, token}, ctx(now_ms: 10))
    assert {:complete, :attach, {:error, :timeout}} in effects
    assert emits(effects) == []
    assert state.links_by_identity == %{}
  end

  test "admitted retained binaries own their backing allocation" do
    {state, id} = attached(:sender, max_message_bytes: 128)
    large = :binary.copy(<<7>>, 1_000_000)
    tiny = binary_part(large, 2, 100)
    {state, _} = SessionEngine.step(state, {:command, :send, {:send, id, tiny, []}}, ctx())
    assert :binary.referenced_byte_size(hd(Map.values(state.outgoing_by_id)).raw) == 100
    {state, id} = attached(:receiver, max_message_bytes: 128)
    {state, _} = SessionEngine.step(state, {:command, :demand, {:demand, id, 1, 128}}, ctx())
    {state, _} = SessionEngine.step(state, {:peer, transfer(9, 5, "a", true), tiny}, ctx())
    assert [part] = state.links_by_identity[id].partial.parts
    assert :binary.referenced_byte_size(part) == 100
  end

  test "Flow omitted initial sequence and delivery count use negotiated initial counters" do
    {state, id} = attached(:sender, initial_outgoing_id: 0xFFFF_FFFF)
    flow = %{peer_flow(9, 2, 10) | next_incoming_id: nil, delivery_count: nil}
    {state, _} = SessionEngine.step(state, {:peer, flow, <<>>}, ctx())
    assert state.phase == :active
    assert state.links_by_identity[id].credit == 2
    {state, effects} = SessionEngine.step(state, {:command, :send, {:send, id, <<1>>, []}}, ctx())
    assert length(data_emits(effects)) == 1
    assert state.next_outgoing_id == 0
  end

  test "zero payload fragments still consume finite fragment allowance" do
    {state, id} = attached(:receiver, max_fragments: 2, max_message_bytes: 8)
    {state, _} = SessionEngine.step(state, {:command, :demand, {:demand, id, 1, 8}}, ctx())
    {state, _} = SessionEngine.step(state, {:peer, transfer(9, 5, "a", true), <<>>}, ctx())

    {state, _} =
      SessionEngine.step(
        state,
        {:peer, %Transfer{handle: Value.uint(9), more: Value.boolean(true)}, <<>>},
        ctx()
      )

    {state, effects} =
      SessionEngine.step(state, {:peer, %Transfer{handle: Value.uint(9)}, <<>>}, ctx())

    assert state.phase == :active
    assert state.incoming_reserved_slots == 0
    assert Enum.any?(emits(effects), fn {_, p, _} -> match?(%Detach{}, p) end)
  end

  test "receiver fragments interleave independently and refusing one Link preserves the other" do
    {state, id1} = attached(:receiver, max_message_bytes: 8, max_incoming_bytes: 32)
    id2 = identity("second", :receiver)

    {state, _} =
      SessionEngine.step(
        state,
        {:command, :attach2, {:attach, id2, [address: Value.string("q")]}},
        ctx()
      )

    {state, _} = SessionEngine.step(state, {:peer, peer_attach(id2, 10), <<>>}, ctx())
    {state, _} = SessionEngine.step(state, {:command, :d1, {:demand, id1, 1, 8}}, ctx())
    {state, _} = SessionEngine.step(state, {:command, :d2, {:demand, id2, 1, 8}}, ctx())
    {state, _} = SessionEngine.step(state, {:peer, transfer(9, 5, "a", true), <<1>>}, ctx())
    {state, _} = SessionEngine.step(state, {:peer, transfer(10, 6, "b", true), <<2>>}, ctx())

    {state, effects} =
      SessionEngine.step(
        state,
        {:peer, %Transfer{handle: Value.uint(9)}, :binary.copy(<<1>>, 8)},
        ctx()
      )

    assert state.phase == :active
    assert deliveries(effects) == []

    {state, effects} =
      SessionEngine.step(state, {:peer, %Transfer{handle: Value.uint(10)}, <<3>>}, ctx())

    assert [{:delivery, ^id2, _, <<2, 3>>, _}] = deliveries(effects)
    assert state.incoming_reserved_slots == 1
    assert state.incoming_bytes == 2
  end

  test "peer Detach removes refused Link controls and cancels Link close deadline" do
    {state, id} = attached(:receiver, max_message_bytes: 4)
    {state, _} = SessionEngine.step(state, {:command, :d, {:demand, id, 1, 4}}, ctx())

    {state, _} =
      SessionEngine.step(
        state,
        {:peer, transfer(9, 5, "a", false), <<1, 2, 3, 4, 5>>},
        ctx(control_frames: 0)
      )

    {state, effects} =
      SessionEngine.step(
        state,
        {:peer, %Detach{handle: Value.uint(9), closed: Value.boolean(true)}, <<>>},
        ctx()
      )

    assert map_size(state.links_by_identity) == 0
    assert state.deadlines == %{}

    assert [{_, %Detach{error: nil}, <<>>}] =
             Enum.filter(emits(effects), fn {_, pdu, _} -> is_struct(pdu, Detach) end)

    {state, effects} = SessionEngine.step(state, :flush, ctx())
    assert emits(effects) == []
    assert state.phase == :active
  end

  test "wire delivery IDs follow first emission when different Links have asymmetric credit" do
    {state, first} = attached(:sender)
    second = identity("second", :sender)

    {state, _} =
      SessionEngine.step(
        state,
        {:command, :attach2, {:attach, second, [address: Value.string("q")]}},
        ctx()
      )

    {state, _} = SessionEngine.step(state, {:peer, peer_attach(second, 10), <<>>}, ctx())
    {state, _} = SessionEngine.step(state, {:command, :a, {:send, first, <<1>>, []}}, ctx())
    {state, _} = SessionEngine.step(state, {:command, :b, {:send, second, <<2>>, []}}, ctx())
    {state, effects} = SessionEngine.step(state, {:peer, peer_flow(10, 1, 10), <<>>}, ctx())

    assert [{_, %Transfer{handle: %Value{value: 1}, delivery_id: %Value{value: 0}}, <<2>>}] =
             data_emits(effects)

    {state, effects} =
      SessionEngine.step(state, {:peer, disposition(0, %Outcome.Accepted{}, true), <<>>}, ctx())

    assert {:complete, :b, {:ok, %Outcome.Accepted{}}} in effects
    refute complete?(effects, :a)
    assert [{:pending, _}] = Map.keys(state.outgoing_by_id)

    {state, effects} = SessionEngine.step(state, {:peer, peer_flow(9, 1, 10), <<>>}, ctx())

    assert [{_, %Transfer{handle: %Value{value: 0}, delivery_id: %Value{value: 1}}, <<1>>}] =
             data_emits(effects)

    {state, effects} =
      SessionEngine.step(state, {:peer, disposition(1, %Outcome.Released{}, true), <<>>}, ctx())

    assert {:complete, :a, {:ok, %Outcome.Released{}}} in effects
    assert state.outgoing_by_id == %{}
  end

  test "oversized host settlement is rejected before operation admission under peer frame budget" do
    {state, id} = attached(:receiver, max_message_bytes: 8)
    {state, _} = SessionEngine.step(state, {:command, :d, {:demand, id, 1, 8}}, ctx())

    {state, effects} =
      SessionEngine.step(state, {:peer, transfer(9, 5, "a", false), <<1>>}, ctx())

    [{:delivery, ^id, token, _, _}] = deliveries(effects)

    outcome = %Outcome.Modified{
      message_annotations:
        Value.map([{Value.symbol("large"), Value.binary(:binary.copy(<<1>>, 1_000_000))}])
    }

    {state, effects} =
      SessionEngine.step(
        state,
        {:command, :settle, {:settle, token, outcome}},
        ctx(max_frame_size: 512, control_frames: 0, control_bytes: 0)
      )

    assert {:complete, :settle, {:error, :settlement_not_admitted}} in effects
    assert state.phase == :active
    assert state.operations == %{}
    assert state.incoming_by_id[5].phase == :delivered
    assert :queue.is_empty(state.control_queue)
  end

  test "both receiver owners detach unknown mandatory annotations before exposing a delivery" do
    for policy <- [:auto, :defer], key <- [Value.symbol("must-understand"), Value.ulong(7)] do
      {state, id} = attached(:receiver, peer_attach_policy: policy)

      {state, _} =
        SessionEngine.step(state, {:command, :demand, {:demand, id, 1, 1_048_576}}, ctx())

      {:ok, raw} =
        GravitonMQ.AMQP10.Codec.Message.encode_sections([
          {:message_annotations, Value.map([{key, Value.boolean(true)}])},
          {:data, Value.binary("private-message")}
        ])

      <<head::binary-size(5), tail::binary>> = raw

      {state, effects} =
        SessionEngine.step(state, {:peer, transfer(9, 5, "tag", true), head}, ctx())

      refute Enum.any?(effects, &match?({:delivery, _, _, _, _}, &1))

      {state, effects} =
        SessionEngine.step(state, {:peer, %Transfer{handle: Value.uint(9)}, tail}, ctx())

      assert [
               {_,
                %Detach{
                  error: %GravitonMQ.AMQP10.Error{
                    condition: %Value{value: "amqp:not-implemented"}
                  }
                }, <<>>}
             ] =
               Enum.filter(emits(effects), &match?({_, %Detach{}, _}, &1))

      refute Enum.any?(effects, &match?({:delivery, _, _, _, _}, &1))
      assert state.incoming_by_id == %{}
      assert state.incoming_reserved_bytes == 0
      assert state.incoming_bytes == 0
    end
  end

  test "optional annotation and floating-point body bytes stay opaque for either receiver" do
    for policy <- [:auto, :defer] do
      {state, id} = attached(:receiver, peer_attach_policy: policy)

      {state, _} =
        SessionEngine.step(state, {:command, :demand, {:demand, id, 1, 1_048_576}}, ctx())

      {:ok, prefix} =
        GravitonMQ.AMQP10.Codec.Message.encode_section(
          {:message_annotations, Value.map([{Value.symbol("x-opt-meta"), Value.boolean(true)}])}
        )

      raw = prefix <> <<0, 0x53, 0x77, 0x72, 0x3F800000::32>>

      {_state, effects} =
        SessionEngine.step(state, {:peer, transfer(9, 5, "tag", false), raw}, ctx())

      assert [{:delivery, ^id, _, ^raw, _}] =
               Enum.filter(effects, &match?({:delivery, _, _, _, _}, &1))
    end
  end

  test "late sender settlement preserves host ownership and unrelated Links" do
    {state, id} = attached(:receiver, max_message_bytes: 16, max_incoming_bytes: 32)
    {state, _} = SessionEngine.step(state, {:command, :demand, {:demand, id, 1, 16}}, ctx())

    {state, effects} =
      SessionEngine.step(state, {:peer, transfer(9, 100, "first", false), <<1, 2>>}, ctx())

    [{:delivery, ^id, token, <<1, 2>>, _}] = deliveries(effects)

    update = %Disposition{
      role: Value.boolean(false),
      first: Value.uint(100),
      settled: Value.boolean(true),
      state: %Outcome.Released{}
    }

    {state, effects} = SessionEngine.step(state, {:peer, update, <<>>}, ctx())
    assert state.phase == :active
    assert state.incoming_bytes == 2
    assert state.incoming_token_to_id[token] == 100
    refute Enum.any?(effects, &match?({:session_error, _}, &1))

    other = identity("other", :receiver)

    {state, effects} =
      SessionEngine.step(
        state,
        {:command, :other, {:attach, other, [address: Value.string("q")]}},
        ctx()
      )

    [{receipt, %Attach{}, _}] = emits(effects)
    {state, _} = SessionEngine.step(state, {:write_result, receipt, :ok}, ctx())
    {state, _} = SessionEngine.step(state, {:peer, peer_attach(other, 10), <<>>}, ctx())
    {state, _} = SessionEngine.step(state, {:command, :more, {:demand, other, 1, 16}}, ctx())

    {state, effects} =
      SessionEngine.step(state, {:peer, transfer(10, 101, "other", false), <<3>>}, ctx())

    assert [{:delivery, ^other, _, <<3>>, _}] = deliveries(effects)

    {state, effects} =
      SessionEngine.step(state, {:command, :local, {:settle, token, %Outcome.Accepted{}}}, ctx())

    assert {:complete, :local, {:ok, %Outcome.Accepted{}}} in effects
    refute Enum.any?(emits(effects), fn {_, pdu, _} -> is_struct(pdu, Disposition) end)
    assert state.phase == :active
    assert state.incoming_bytes == 1
    refute Map.has_key?(state.incoming_token_to_id, token)
  end

  test "sender settlement during fragmentation retains the partial delivery and reservation" do
    {state, id} = attached(:receiver, max_message_bytes: 16)
    {state, _} = SessionEngine.step(state, {:command, :demand, {:demand, id, 1, 16}}, ctx())

    {state, effects} =
      SessionEngine.step(state, {:peer, transfer(9, 100, "first", true), <<1>>}, ctx())

    assert deliveries(effects) == []

    update = %Disposition{
      role: Value.boolean(false),
      first: Value.uint(100),
      settled: Value.boolean(true)
    }

    {state, _} = SessionEngine.step(state, {:peer, update, <<>>}, ctx())
    assert state.phase == :active
    assert state.incoming_reserved_slots == 1
    assert state.incoming_reserved_bytes == 16
    assert state.incoming_bytes == 1
    assert state.links_by_identity[id].partial.id == 100

    {state, effects} =
      SessionEngine.step(state, {:peer, transfer(9, 100, "first", false), <<2>>}, ctx())

    [{:delivery, ^id, token, <<1, 2>>, _}] = deliveries(effects)

    {state, effects} =
      SessionEngine.step(state, {:command, :local, {:settle, token, %Outcome.Accepted{}}}, ctx())

    assert {:complete, :local, {:ok, %Outcome.Accepted{}}} in effects
    refute Enum.any?(emits(effects), fn {_, pdu, _} -> is_struct(pdu, Disposition) end)
    assert state.incoming_by_id == %{}
    assert state.incoming_reserved_slots == 0
    assert state.incoming_reserved_bytes == 0
    assert state.incoming_bytes == 0
  end

  test "sender terminal state is independent of the later host outcome" do
    {state, id} = attached(:receiver, max_message_bytes: 16)
    {state, _} = SessionEngine.step(state, {:command, :demand, {:demand, id, 1, 16}}, ctx())

    {state, effects} =
      SessionEngine.step(state, {:peer, transfer(9, 100, "first", false), <<1>>}, ctx())

    [{:delivery, ^id, token, _, _}] = deliveries(effects)

    update = %Disposition{
      role: Value.boolean(false),
      first: Value.uint(100),
      state: %Outcome.Released{}
    }

    {state, _} = SessionEngine.step(state, {:peer, update, <<>>}, ctx())
    assert state.phase == :active
    assert state.incoming_by_id[100].peer_state == %Outcome.Released{}
    refute state.incoming_by_id[100].peer_settled

    {state, effects} =
      SessionEngine.step(state, {:command, :local, {:settle, token, %Outcome.Accepted{}}}, ctx())

    [{receipt, %Disposition{state: %Outcome.Accepted{}}, _}] = emits(effects)
    {state, effects} = SessionEngine.step(state, {:write_result, receipt, :ok}, ctx())
    assert {:complete, :local, {:ok, %Outcome.Accepted{}}} in effects
    assert state.phase == :active
  end

  test "wrapped sender settlement range updates only its exact bounded delivery IDs" do
    {state, id} = attached(:receiver, max_message_bytes: 16)
    {state, _} = SessionEngine.step(state, {:command, :demand, {:demand, id, 3, 48}}, ctx())

    {state, tokens} =
      Enum.reduce([0xFFFF_FFFF, 0, 1], {state, []}, fn delivery_id, {state, tokens} ->
        {state, effects} =
          SessionEngine.step(
            state,
            {:peer, transfer(9, delivery_id, Integer.to_string(delivery_id), false), <<1>>},
            ctx()
          )

        [{:delivery, ^id, token, _, _}] = deliveries(effects)
        {state, tokens ++ [token]}
      end)

    update = %Disposition{
      role: Value.boolean(false),
      first: Value.uint(0xFFFF_FFFF),
      last: Value.uint(0),
      settled: Value.boolean(true)
    }

    {state, _} = SessionEngine.step(state, {:peer, update, <<>>}, ctx())
    assert map_size(state.incoming_by_id) == 3
    assert state.incoming_by_id[0xFFFF_FFFF].peer_settled
    assert state.incoming_by_id[0].peer_settled
    refute state.incoming_by_id[1].peer_settled

    {state, _} =
      Enum.reduce(Enum.take(tokens, 2), {state, []}, fn token, {state, _} ->
        {state, effects} =
          SessionEngine.step(
            state,
            {:command, token, {:settle, token, %Outcome.Accepted{}}},
            ctx()
          )

        assert {:complete, token, {:ok, %Outcome.Accepted{}}} in effects
        refute Enum.any?(emits(effects), fn {_, pdu, _} -> is_struct(pdu, Disposition) end)
        {state, effects}
      end)

    assert Map.keys(state.incoming_by_id) == [1]
    assert state.incoming_bytes == 1

    {state, effects} =
      SessionEngine.step(
        state,
        {:command, :third, {:settle, List.last(tokens), %Outcome.Accepted{}}},
        ctx()
      )

    [{receipt, %Disposition{first: %Value{value: 1}}, _}] = emits(effects)
    {state, _} = SessionEngine.step(state, {:write_result, receipt, :ok}, ctx())
    assert state.incoming_by_id == %{}
    assert state.incoming_reserved_slots == 0
    assert state.incoming_reserved_bytes == 0
  end

  for emitted? <- [false, true] do
    @settle_emitted emitted?
    test "sender settlement completes an already #{(@settle_emitted && "emitted") || "queued"} host settlement once" do
      {state, id} = attached(:receiver, max_message_bytes: 16)
      {state, _} = SessionEngine.step(state, {:command, :demand, {:demand, id, 1, 16}}, ctx())

      {state, effects} =
        SessionEngine.step(state, {:peer, transfer(9, 100, "first", false), <<1>>}, ctx())

      [{:delivery, ^id, token, _, _}] = deliveries(effects)

      blocked =
        if @settle_emitted,
          do: ctx(),
          else: ctx(write_frames: 0, write_bytes: 0, control_frames: 0, control_bytes: 0)

      {state, writes} =
        SessionEngine.step(
          state,
          {:command, :local, {:settle, token, %Outcome.Accepted{}}},
          blocked
        )

      {state, effects} =
        SessionEngine.step(
          state,
          {:peer,
           %Disposition{
             role: Value.boolean(false),
             first: Value.uint(100),
             settled: Value.boolean(true)
           }, <<>>},
          blocked
        )

      assert state.phase == :active
      assert {:complete, :local, {:ok, %Outcome.Accepted{}}} in effects
      assert state.incoming_by_id == %{}
      {state, effects} = SessionEngine.step(state, :flush, ctx())
      refute Enum.any?(emits(effects), fn {_, pdu, _} -> is_struct(pdu, Disposition) end)
      refute complete?(effects, :local)

      for {receipt, %Disposition{}, _} <- emits(writes) do
        {_state, effects} = SessionEngine.step(state, {:write_result, receipt, :ok}, ctx())
        refute complete?(effects, :local)
      end
    end
  end

  test "errored Links reject handle and role-correct delivery references until peer Detach" do
    for role <- [:sender, :receiver] do
      {state, identity} = attached(role)
      {state, id} = live_delivery(state, identity, role)
      error = %GravitonMQ.AMQP10.Error{condition: Value.symbol("amqp:internal-error")}

      {state, effects} =
        SessionEngine.step(state, {:command, :detach_error, {:detach, identity, error}}, ctx())

      state = acknowledge_all(state, effects)

      healthy = identity("healthy", role)

      {state, effects} =
        SessionEngine.step(
          state,
          {:command, :healthy, {:attach, healthy, [address: Value.string("q")]}},
          ctx()
        )

      state = acknowledge_all(state, effects)
      {state, effects} = SessionEngine.step(state, {:peer, peer_attach(healthy, 10), <<>>}, ctx())
      assert {:complete, :healthy, {:ok, healthy}} in effects
      assert state.phase == :active

      for pdu <- [
            peer_flow(9, 1, 100),
            transfer(9, 101, "late", false),
            peer_attach(identity, 9),
            peer_attach(identity, 11),
            %Disposition{
              role: Value.boolean(role == :sender),
              first: Value.uint(id),
              settled: Value.boolean(true)
            }
          ] do
        {closed, effects} = SessionEngine.step(state, {:peer, pdu, <<>>}, ctx())
        assert closed.phase == :closed
        assert {:session_error, :errant_link} in effects
      end

      wrong_role = %Disposition{
        role: Value.boolean(role != :sender),
        first: Value.uint(id),
        settled: Value.boolean(true)
      }

      {unchanged, effects} = SessionEngine.step(state, {:peer, wrong_role, <<>>}, ctx())
      assert unchanged.phase == :active
      refute Enum.any?(effects, &match?({:session_error, _}, &1))

      {state, _} =
        SessionEngine.step(
          state,
          {:peer, %Detach{handle: Value.uint(9), closed: Value.boolean(true)}, <<>>},
          ctx()
        )

      refute Map.has_key?(state.links_by_identity, identity)
      assert state.links_by_identity[healthy].phase == :attached

      {state, effects} =
        SessionEngine.step(
          state,
          {:command, :reuse, {:attach, identity, [address: Value.string("q")]}},
          ctx()
        )

      assert state.phase == :active
      assert [{_, %Attach{}, <<>>}] = emits(effects)
    end
  end

  test "in-flight Flow and Transfer after a local Detach keep the Session and its accounting" do
    {state, identity} = attached(:receiver)
    {state, 100} = live_delivery(state, identity, :receiver)

    {state, effects} =
      SessionEngine.step(state, {:command, :clean_detach, {:detach, identity}}, ctx())

    assert [{_, %Detach{}, <<>>}] = emits(effects)

    for state <- [state, acknowledge_all(state, effects)] do
      assert state.links_by_identity[identity].phase in [:detach_pending, :detach_sent]
      {state, effects} = SessionEngine.step(state, {:peer, peer_flow(9, 5, 100), <<>>}, ctx())
      assert state.phase == :active
      refute Enum.any?(effects, &match?({:session_error, _}, &1))
      next_incoming_id = state.next_incoming_id

      state =
        Enum.reduce(
          [
            {transfer(9, 101, "first", true), "a"},
            {%Transfer{handle: Value.uint(9), more: Value.boolean(true)}, "b"},
            {%{transfer(9, 101, "first", false) | delivery_tag: nil}, "c"}
          ],
          state,
          fn {pdu, payload}, state ->
            {state, effects} = SessionEngine.step(state, {:peer, pdu, payload}, ctx())
            assert state.phase == :active
            refute Enum.any?(effects, &match?({:session_error, _}, &1))
            assert deliveries(effects) == []
            state
          end
        )

      assert state.next_incoming_id == Serial.add(next_incoming_id, 3)
      assert state.last_remote_delivery_id == 101
      refute Map.has_key?(state.incoming_by_id, 101)

      # A skipped delivery-id is still a Session-level sequence violation.
      {closed, effects} =
        SessionEngine.step(state, {:peer, transfer(9, 103, "gap", false), "x"}, ctx())

      assert closed.phase == :closed
      assert {:session_error, :invalid_delivery_sequence} in effects

      {state, effects} =
        SessionEngine.step(
          state,
          {:peer, %Detach{handle: Value.uint(9), closed: Value.boolean(true)}, <<>>},
          ctx()
        )

      assert {:link_event, {:detached, identity, :link_detached}} in effects
      refute Map.has_key?(state.links_by_identity, identity)
    end
  end

  test "an internally refused Link treats the peer's in-flight continuation as errant" do
    # AMQP 1.0 2.6.5: once detached with an error, any input other than Detach
    # for that endpoint terminates the Session with errant-link.
    {state, identity} = attached(:receiver, max_message_bytes: 4)

    {state, _} =
      SessionEngine.step(state, {:command, :demand, {:demand, identity, 1, 4}}, ctx())

    {state, _} = SessionEngine.step(state, {:peer, transfer(9, 100, "big", true), "abc"}, ctx())

    {state, effects} =
      SessionEngine.step(
        state,
        {:peer, %Transfer{handle: Value.uint(9), more: Value.boolean(true)}, "de"},
        ctx()
      )

    assert {:link_event, {:refused, identity, :message_size_exceeded}} in effects
    assert Enum.any?(emits(effects), &match?({_, %Detach{error: %{}}, <<>>}, &1))
    assert state.links_by_identity[identity].error_detach?
    assert state.incoming_by_id == %{}

    {closed, effects} =
      SessionEngine.step(
        state,
        {:peer, %Transfer{handle: Value.uint(9), delivery_id: Value.uint(100)}, "f"},
        ctx()
      )

    assert closed.phase == :closed
    assert {:session_error, :errant_link} in effects

    {state, effects} =
      SessionEngine.step(
        state,
        {:peer, %Detach{handle: Value.uint(9), closed: Value.boolean(true)}, <<>>},
        ctx()
      )

    assert state.phase == :active
    assert {:link_event, {:detached, identity, :link_detached}} in effects
    assert state.links_by_identity == %{}
  end

  test "clean Detach leaves late role-correct Disposition outside the errant-Link guard" do
    for role <- [:sender, :receiver] do
      {state, identity} = attached(role)
      {state, id} = live_delivery(state, identity, role)

      {state, effects} =
        SessionEngine.step(state, {:command, :clean_detach, {:detach, identity}}, ctx())

      state = acknowledge_all(state, effects)

      disposition = %Disposition{
        role: Value.boolean(role == :sender),
        first: Value.uint(id),
        settled: Value.boolean(true)
      }

      {state, effects} = SessionEngine.step(state, {:peer, disposition, <<>>}, ctx())
      assert state.phase == :active
      refute Enum.any?(effects, &match?({:session_error, :errant_link}, &1))
    end
  end

  test "internally refused payload retains only bounded delivery references until peer Detach" do
    {state, identity} = attached(:receiver)

    {state, _} =
      SessionEngine.step(state, {:command, :demand, {:demand, identity, 1, 1_048_576}}, ctx())

    {:ok, raw} =
      GravitonMQ.AMQP10.Codec.Message.encode_sections([
        {:message_annotations, Value.map([{Value.symbol("mandatory-unknown"), Value.uint(1)}])},
        {:data, Value.binary("body")}
      ])

    {state, effects} =
      SessionEngine.step(state, {:peer, transfer(9, 100, "refused", false), raw}, ctx())

    assert Enum.any?(emits(effects), &match?({_, %Detach{error: _}, _}, &1))
    assert state.incoming_by_id == %{}
    assert state.incoming_bytes == 0

    disposition = %Disposition{
      role: Value.boolean(false),
      first: Value.uint(100),
      settled: Value.boolean(true)
    }

    {closed, effects} = SessionEngine.step(state, {:peer, disposition, <<>>}, ctx())
    assert closed.phase == :closed
    assert {:session_error, :errant_link} in effects

    {state, _} =
      SessionEngine.step(
        state,
        {:peer, %Detach{handle: Value.uint(9), closed: Value.boolean(true)}, <<>>},
        ctx()
      )

    assert state.links_by_identity == %{}
  end

  test "error-ID markers remain bounded through uint-wrap ranges and repeated Detach/reuse" do
    for role <- [:sender, :receiver] do
      {state, identity} =
        attached(role,
          max_links: 1,
          max_incoming_deliveries: 1,
          max_outgoing_deliveries: 1,
          initial_delivery_id: 0xFFFF_FFFF
        )

      Enum.reduce(0..2, state, fn iteration, state ->
        id = rem(0xFFFF_FFFF + iteration, 0x1_0000_0000)

        state =
          case role do
            :sender ->
              {state, _} = SessionEngine.step(state, {:peer, peer_flow(9, 1, 100), <<>>}, ctx())

              {state, effects} =
                SessionEngine.step(
                  state,
                  {:command, {:send, iteration}, {:send, identity, "bounded-secret-body", []}},
                  ctx()
                )

              acknowledge_all(state, effects)

            :receiver ->
              {state, _} =
                SessionEngine.step(
                  state,
                  {:command, {:demand, iteration}, {:demand, identity, 1, 1_048_576}},
                  ctx()
                )

              {state, _} =
                SessionEngine.step(
                  state,
                  {:peer, transfer(9, id, "tag", false), "bounded-secret-body"},
                  ctx()
                )

              state
          end

        error = %GravitonMQ.AMQP10.Error{condition: Value.symbol("amqp:internal-error")}

        {state, effects} =
          SessionEngine.step(
            state,
            {:command, {:detach, iteration}, {:detach, identity, error}},
            ctx()
          )

        state = acknowledge_all(state, effects)
        marker = state.links_by_identity[identity]
        assert marker.error_detach?
        ids = if role == :sender, do: marker.error_outgoing_ids, else: marker.error_incoming_ids
        assert ids == MapSet.new([id])

        refute inspect({marker.error_incoming_ids, marker.error_outgoing_ids}) =~
                 "bounded-secret-body"

        first = rem(id + 0xFFFF_FFFF, 0x1_0000_0000)
        last = rem(id + 1, 0x1_0000_0000)

        pdu = %Disposition{
          role: Value.boolean(role == :sender),
          first: Value.uint(first),
          last: Value.uint(last),
          settled: Value.boolean(true)
        }

        {closed, effects} = SessionEngine.step(state, {:peer, pdu, <<>>}, ctx())
        assert {:session_error, :errant_link} in effects
        assert closed.links_by_identity == %{}
        {down, _} = SessionEngine.step(state, {:transport_down, :closed}, ctx())
        assert down.links_by_identity == %{}

        {state, _} =
          SessionEngine.step(
            state,
            {:peer, %Detach{handle: Value.uint(9), closed: Value.boolean(true)}, <<>>},
            ctx()
          )

        assert state.links_by_identity == %{}
        assert state.incoming_by_id == %{}
        assert state.outgoing_by_id == %{}

        {state, effects} =
          SessionEngine.step(
            state,
            {:command, {:attach, iteration}, {:attach, identity, [address: Value.string("q")]}},
            ctx()
          )

        state = acknowledge_all(state, effects)
        {state, _} = SessionEngine.step(state, {:peer, peer_attach(identity, 9), <<>>}, ctx())
        assert state.links_by_identity[identity].error_incoming_ids == MapSet.new()
        assert state.links_by_identity[identity].error_outgoing_ids == MapSet.new()
        state
      end)
    end
  end

  test "receiver recovery requires a bounded timeout and up to 64 distinct binary tags" do
    {state, _} = active()
    tag = Value.binary("t")

    for {role, opts} <- [
          {:sender, [resume_timeout: 301]},
          {:receiver, [resume_timeout: 0]},
          {:receiver, [resume_timeout: 301]},
          {:receiver, [resume_timeout: 1.0]},
          {:receiver, [resume_tags: []]},
          {:receiver, [durable_terminus: true]},
          {:receiver, [resume_timeout: 1, durable_terminus: 2]},
          {:sender, [resume_timeout: 1, durable_terminus: 2]},
          {:receiver, [resume_timeout: 1, resume_tags: for(n <- 1..65, do: Value.binary(<<n>>))]},
          {:receiver, [resume_timeout: 1, resume_tags: [tag, tag]]},
          {:receiver, [resume_timeout: 1, resume_tags: [Value.string("t")]]},
          {:receiver, [resume_timeout: 1, resume_tags: [Value.binary(:binary.copy("a", 33))]]}
        ] do
      command = {:attach, identity("recover", role), [address: Value.string("q")] ++ opts}

      assert {^state, [{:complete, :bad, {:error, :attach_not_admitted}}]} =
               SessionEngine.step(state, {:command, :bad, command}, ctx())
    end
  end

  test "recovery admission is deferred and requires complete matching null-state maps" do
    tag = Value.binary("t")
    {client, receiver, request} = resume_request([tag])
    assert request.source.expiry_policy == Value.symbol("link-detach")
    assert request.source.timeout == Value.uint(30)
    assert request.source.durable == Value.uint(0)
    assert request.unsettled == Value.map([{tag, Value.null()}])

    {auto, _} = active()
    {_, effects} = SessionEngine.step(auto, {:peer, request, <<>>}, ctx())
    assert [{_, %Attach{source: nil}, _}, {_, %Detach{}, _}] = emits(effects)

    {broker, _} = active(peer_attach_policy: :defer)

    {:ok, accepted} =
      GravitonMQ.AMQP10.Codec.DeliveryState.encode_value(
        %Outcome.Accepted{},
        :value_encode,
        :invalid_value
      )

    for bad <- [
          %{request | incomplete_unsettled: Value.boolean(true)},
          %{request | unsettled: Value.map([{tag, accepted}])},
          %{request | unsettled: Value.map([{tag, Value.null()}, {tag, Value.null()}])},
          %{
            request
            | unsettled: Value.map(for n <- 1..65, do: {Value.binary(<<n>>), Value.null()})
          },
          %{request | source: %{request.source | timeout: Value.uint(301)}},
          %{request | source: %{request.source | durable: Value.uint(1)}},
          %{request | role: Value.boolean(false), initial_delivery_count: Value.uint(0)}
        ] do
      {_, effects} = SessionEngine.step(broker, {:peer, bad, <<>>}, ctx())
      assert [{_, %Attach{source: nil}, _}, {_, %Detach{}, _}] = emits(effects)
    end

    {broker, events} = SessionEngine.step(broker, {:peer, request, <<>>}, ctx())
    assert [{:link_event, {:attach_requested, sender, token, ^request}} | _] = events

    for command <- [
          {:accept_link, sender, token},
          {:accept_link, sender, token, [Value.binary("x")]},
          {:accept_link, sender, token, [tag, tag]}
        ] do
      assert {^broker, [{:complete, :bad, {:error, :link_not_admitted}}]} =
               SessionEngine.step(broker, {:command, :bad, command}, ctx())
    end

    reply = %{peer_attach(receiver, 9) | source: request.source, unsettled: request.unsettled}

    for bad <- [
          %{reply | source: %{request.source | durable: Value.uint(2)}},
          %{reply | source: %{request.source | timeout: Value.uint(29)}},
          %{reply | source: %{request.source | address: Value.string("other")}},
          %{reply | source: %Source{address: Value.string("q")}},
          %{reply | unsettled: nil},
          %{reply | incomplete_unsettled: Value.boolean(true)},
          %{
            reply
            | unsettled: Value.map(for n <- 1..65, do: {Value.binary(<<n>>), Value.null()})
          },
          %{reply | unsettled: Value.map([{tag, accepted}])}
        ] do
      {_, effects} = SessionEngine.step(client, {:peer, bad, <<>>}, ctx())
      assert {:complete, :attach, {:error, :unsupported_link}} in effects
    end
  end

  test "a receiver reconciles independent complete maps without admitting sender-only replay" do
    ours = for n <- 1..16, do: Value.binary(<<n>>)

    for offset <- [15, 16] do
      theirs = for n <- 1..16, do: {Value.binary(<<n + offset>>), Value.null()}
      {client, receiver, request} = resume_request(ours)
      reply = %{peer_attach(receiver, 9) | source: request.source, unsettled: Value.map(theirs)}
      {client, effects} = SessionEngine.step(client, {:peer, reply, <<>>}, ctx())
      assert {:complete, :attach, {:ok, receiver}} in effects
      assert client.links_by_identity[receiver].resume_tags == Enum.drop(ours, offset)

      {client, _} =
        SessionEngine.step(client, {:command, :demand, {:demand, receiver, 1, 1_048_576}}, ctx())

      bad = %{transfer(9, 1, <<17>>, false) | resume: Value.boolean(true)}
      {_, effects} = SessionEngine.step(client, {:peer, bad, "unknown"}, ctx())
      assert {:link_event, {:refused, receiver, :unsupported_transfer}} in effects
    end
  end

  test "initial, empty and receiver-only maps do not mark fresh deliveries resumed" do
    for {ours, theirs} <- [{nil, nil}, {[], []}, {[Value.binary("old")], []}] do
      {client, receiver, broker, sender} = resume_pair(ours, theirs)
      assert client.links_by_identity[receiver].resume_tags == []
      assert broker.links_by_identity[sender].resume_tags == []

      assert client.links_by_identity[receiver].remote_unsettled ==
               if(is_nil(theirs), do: nil, else: Value.map([]))

      assert {^client, [{:complete, :hold, {:error, :suspend_not_admitted}}]} =
               SessionEngine.step(client, {:command, :hold, {:suspend, receiver}}, ctx())

      {client, _} =
        SessionEngine.step(client, {:command, :demand, {:demand, receiver, 2, 2_097_152}}, ctx())

      first = transfer(0, 17, "fresh", false)

      {_, invalid} =
        SessionEngine.step(client, {:peer, %{first | resume: Value.boolean(true)}, "raw"}, ctx())

      assert {:link_event, {:refused, receiver, :unsupported_transfer}} in invalid
      {client, result} = SessionEngine.step(client, {:peer, first, "raw"}, ctx())
      assert [{:delivery, ^receiver, _, "raw", metadata}] = deliveries(result)
      refute Map.has_key?(metadata, :resumed)

      {_, next} =
        SessionEngine.step(client, {:peer, transfer(0, 18, "second", false), "next"}, ctx())

      assert [{:delivery, ^receiver, _, "next", metadata}] = deliveries(next)
      refute Map.has_key?(metadata, :resumed)
    end
  end

  test "a shared tag requires the first whole delivery to resume exactly once, even when fragmented" do
    tag = Value.binary("old")
    {client, receiver, broker, sender} = resume_pair([tag], [tag])
    assert client.links_by_identity[receiver].resume_tags == [tag]
    assert broker.links_by_identity[sender].resume_tags == [tag]

    {client, _} =
      SessionEngine.step(client, {:command, :demand, {:demand, receiver, 2, 2_097_152}}, ctx())

    {broker, _} = SessionEngine.step(broker, {:peer, peer_flow(0, 2, 100), <<>>}, ctx())

    for bad <- [
          transfer(0, 7, "old", false),
          %{transfer(0, 7, "wrong", false) | resume: Value.boolean(true)}
        ] do
      {_, effects} = SessionEngine.step(client, {:peer, bad, "bad"}, ctx())
      assert {:link_event, {:refused, receiver, :unsupported_transfer}} in effects
      assert deliveries(effects) == []
    end

    other = {:command, :other, {:send, sender, "new", [delivery_tag: Value.binary("new")]}}

    assert {^broker, [{:complete, :other, {:error, :send_not_admitted}}]} =
             SessionEngine.step(broker, other, ctx())

    body = :binary.copy("m", 1200)

    {broker, sent} =
      SessionEngine.step(
        broker,
        {:command, :send, {:send, sender, body, [delivery_tag: tag]}},
        ctx()
      )

    assert [{_, first, part}, {_, last, rest}] = data_emits(sent)
    assert first.delivery_id == Value.uint(0)
    assert first.delivery_tag == tag and first.resume == Value.boolean(true)
    assert is_nil(last.resume) and is_nil(last.delivery_id)

    assert broker.links_by_identity[sender].resume_tags == []
    assert %{messages: 1} = SessionEngine.send_capacity(broker, sender, ctx())

    {client, result} = SessionEngine.step(client, {:peer, wire_pdu(first), part}, ctx())
    assert deliveries(result) == []
    {client, result} = SessionEngine.step(client, {:peer, wire_pdu(last), rest}, ctx())

    assert [
             {:delivery, ^receiver, token, ^body,
              %{delivery_tag: ^tag, delivery_id: 0, resumed: true}}
           ] = deliveries(result)

    {client, result} =
      SessionEngine.step(client, {:command, :done, {:settle, token, %Outcome.Accepted{}}}, ctx())

    [{_, disposition, _}] = emits(result)
    client = acknowledge_all(client, result)

    {broker, _} =
      SessionEngine.step(acknowledge_all(broker, sent), {:peer, disposition, <<>>}, ctx())

    {_, sent} = SessionEngine.step(broker, other, ctx())
    assert [{_, fresh, "new"}] = data_emits(sent)
    assert fresh.delivery_id == Value.uint(1)
    assert is_nil(fresh.resume)
    {_, result} = SessionEngine.step(client, {:peer, wire_pdu(fresh), "new"}, ctx())
    assert [{:delivery, ^receiver, _, "new", metadata}] = deliveries(result)
    refute Map.has_key?(metadata, :resumed)
  end

  test "sender capacity accounts for full initial and resumed tags at the frame limit" do
    tag = Value.binary(<<0::128>>)
    context = ctx(max_frame_size: 512, max_data_frame_bytes: 512)

    limits =
      for tags <- [nil, [tag]] do
        {_, _, broker, sender} = resume_pair(tags, tags)
        {broker, _} = SessionEngine.step(broker, {:peer, peer_flow(0, 1, 100), <<>>}, context)

        broker = %{
          broker
          | options: %{broker.options | max_fragments: 1},
            next_delivery_id: 0xFFFF_FFFF
        }

        %{messages: 1, bytes: bytes} = SessionEngine.send_capacity(broker, sender, context)
        body = :binary.copy("a", bytes)
        send = {:send, sender, body, [delivery_tag: tag]}
        {_, effects} = SessionEngine.step(broker, {:command, :send, send}, context)
        assert [{_, pdu, ^body}] = data_emits(effects)
        assert pdu.delivery_id == Value.uint(0xFFFF_FFFF)
        assert {:ok, encoded} = Performative.encode(%{pdu | more: Value.boolean(true)})
        assert byte_size(encoded) + bytes + 8 == 512
        bytes
      end

    [fresh, resumed] = limits
    assert resumed < fresh
  end

  test "a queued send timing out before credit does not consume the resume tag" do
    tag = Value.binary("old")
    {_, _, broker, sender} = resume_pair([tag], [tag])
    command = {:send, sender, "payload", [delivery_tag: tag, timeout: 10]}

    {broker, [{:deadline, key, token, 10}]} =
      SessionEngine.step(broker, {:command, :send, command}, ctx())

    {broker, events} = SessionEngine.step(broker, {:timeout, key, token}, ctx(now_ms: 10))
    assert {:complete, :send, {:error, :timeout}} in events
    assert broker.links_by_identity[sender].resume_tags == [tag]
    {broker, _} = SessionEngine.step(broker, {:peer, peer_flow(0, 1, 100), <<>>}, ctx(now_ms: 10))
    {_, sent} = SessionEngine.step(broker, {:command, :retry, command}, ctx(now_ms: 11))

    assert [{_, %Transfer{resume: %Value{value: true}, delivery_tag: ^tag}, "payload"}] =
             data_emits(sent)
  end

  test "durable Sources reject same-session suspension even with an empty map" do
    {client, receiver, broker, sender} = resume_pair([], [], durable_terminus: true)

    for {session, identity} <- [{client, receiver}, {broker, sender}] do
      assert {^session, [{:complete, :hold, {:error, :suspend_not_admitted}}]} =
               SessionEngine.step(session, {:command, :hold, {:suspend, identity}}, ctx())

      peer = %Detach{handle: Value.uint(0), closed: Value.boolean(false)}
      {session, effects} = SessionEngine.step(session, {:peer, peer, <<>>}, ctx())
      assert [{_, %Detach{closed: %Value{value: true}}, <<>>}] = emits(effects)
      assert {:link_event, {:detached, identity, :link_detached}} in effects
      refute Map.has_key?(session.links_by_identity, identity)

      assert {^session, [{:complete, :back, {:error, :recovery_not_admitted}}]} =
               SessionEngine.step(session, {:command, :back, {:recover_link, identity}}, ctx())
    end
  end

  test "a recovered receiver initializes credit from the new sender's delivery count" do
    tag = Value.binary("old")
    {client, receiver, request} = resume_request([tag], durable_terminus: true)

    reply = %{
      peer_attach(receiver, 9)
      | source: request.source,
        unsettled: request.unsettled,
        initial_delivery_count: Value.uint(0xFFFF_FFFF)
    }

    {client, _} = SessionEngine.step(client, {:peer, wire_pdu(reply), <<>>}, ctx())

    {client, events} =
      SessionEngine.step(client, {:command, :demand, {:demand, receiver, 2, 2_097_152}}, ctx())

    assert [{_, %Flow{delivery_count: %Value{value: 0xFFFF_FFFF}}, <<>>}] = emits(events)
    first = %{transfer(9, 55, "old", false) | resume: Value.boolean(true)}
    {client, events} = SessionEngine.step(client, {:peer, first, "payload"}, ctx())
    assert [{:delivery, _, _, _, %{delivery_id: 55, resumed: true}}] = deliveries(events)
    assert client.links_by_identity[receiver].delivery_count == 0
    assert client.links_by_identity[receiver].credit == 1
  end

  test "durable Source requires exact negotiation, including on an initial Attach" do
    {client, receiver, request} = resume_request(nil, durable_terminus: true)
    assert request.source.durable == Value.uint(2)
    assert is_nil(request.unsettled)

    for durable <- [nil, Value.uint(0), Value.uint(1)] do
      reply = %{peer_attach(receiver, 9) | source: %{request.source | durable: durable}}
      {_, events} = SessionEngine.step(client, {:peer, wire_pdu(reply), <<>>}, ctx())
      assert {:complete, :attach, {:error, :unsupported_link}} in events
    end

    {client, receiver, broker, sender} = resume_pair(nil, nil, durable_terminus: true)
    assert client.links_by_identity[receiver].source.durable == Value.uint(2)
    assert broker.links_by_identity[sender].source.durable == Value.uint(2)
  end

  test "resumes the shared tags by identity, then permits a fresh transfer before settlement" do
    [a, b, c, lost] = Enum.map(~w(a b c lost), &Value.binary/1)

    {client, receiver, broker, sender} =
      resume_pair([a, lost, b, c], [b, c, a], durable_terminus: true)

    assert client.links_by_identity[receiver].resume_tags == [a, b, c]
    assert broker.links_by_identity[sender].resume_tags == [b, c, a]

    {client, _} =
      SessionEngine.step(client, {:command, :demand, {:demand, receiver, 4, 4_194_304}}, ctx())

    {broker, _} = SessionEngine.step(broker, {:peer, peer_flow(0, 4, 100), <<>>}, ctx())
    broker = %{broker | next_delivery_id: 0xFFFF_FFFE}
    fresh = {:command, :fresh, {:send, sender, "fresh", [delivery_tag: Value.binary("fresh")]}}

    {client, broker} =
      Enum.reduce([{c, 0xFFFF_FFFE}, {b, 0xFFFF_FFFF}, {a, 0}], {client, broker}, fn {tag, id},
                                                                                     {client,
                                                                                      broker} ->
        assert {^broker, [{:complete, :fresh, {:error, :send_not_admitted}}]} =
                 SessionEngine.step(broker, fresh, ctx())

        {_, error} =
          SessionEngine.step(client, {:peer, transfer(0, id, "fresh", false), "new"}, ctx())

        assert {:link_event, {:refused, receiver, :unsupported_transfer}} in error

        assert %{messages: 1} = SessionEngine.send_capacity(broker, sender, ctx())

        {broker, sent} =
          SessionEngine.step(
            broker,
            {:command, id, {:send, sender, "old", [delivery_tag: tag]}},
            ctx()
          )

        assert [{_, pdu, "old"}] = data_emits(sent)
        assert pdu.delivery_id == Value.uint(id)
        assert pdu.delivery_tag == tag
        assert pdu.resume == Value.boolean(true)

        {client, received} = SessionEngine.step(client, {:peer, wire_pdu(pdu), "old"}, ctx())

        assert [
                 {:delivery, ^receiver, _, "old",
                  %{delivery_id: ^id, delivery_tag: ^tag, resumed: true}}
               ] = deliveries(received)

        {client, acknowledge_all(broker, sent)}
      end)

    assert client.links_by_identity[receiver].resume_tags == []
    assert broker.links_by_identity[sender].resume_tags == []
    {broker, sent} = SessionEngine.step(broker, fresh, ctx())
    assert [{_, pdu, "fresh"}] = data_emits(sent)
    assert pdu.delivery_id == Value.uint(1)
    assert is_nil(pdu.resume)
    assert map_size(broker.outgoing_by_id) == 4
    {_, received} = SessionEngine.step(client, {:peer, wire_pdu(pdu), "fresh"}, ctx())
    assert [{:delivery, ^receiver, _, "fresh", metadata}] = deliveries(received)
    refute Map.has_key?(metadata, :resumed)
  end

  test "16 whole tags fit a minimum frame and cap credit and capacity until settlement" do
    tags = for i <- 1..16, do: Value.binary(<<i::128>>)
    options = [durable_terminus: true, max_message_bytes: 64]
    context = ctx(max_frame_size: 512, max_data_frame_bytes: 512)
    {client, receiver, broker, sender} = resume_pair(tags, tags, options, context)
    demand = {:command, :demand, {:demand, receiver, 17, 17 * 64}}
    {client, events} = SessionEngine.step(client, demand, context)
    assert {:complete, :demand, {:ok, 16}} in events
    assert client.incoming_reserved_slots == 16
    assert client.incoming_reserved_bytes == 16 * 64

    assert {^client, [{:complete, :demand, {:error, :demand_not_admitted}}]} =
             SessionEngine.step(client, demand, context)

    {broker, _} = SessionEngine.step(broker, {:peer, peer_flow(0, 17, 100), <<>>}, context)

    {client, broker, token} =
      Enum.reduce(tags, {client, broker, nil}, fn tag, {client, broker, _} ->
        assert %{messages: 1} = SessionEngine.send_capacity(broker, sender, context)
        send = {:send, sender, "body", [delivery_tag: tag]}
        {broker, events} = SessionEngine.step(broker, {:command, tag, send}, context)
        assert [{_, pdu, "body"}] = data_emits(events)
        {client, result} = SessionEngine.step(client, {:peer, wire_pdu(pdu), "body"}, context)
        assert [{:delivery, ^receiver, token, "body", %{resumed: true}}] = deliveries(result)
        {client, acknowledge_all(broker, events), token}
      end)

    assert broker.links_by_identity[sender].credit == 1
    assert %{messages: 0} = SessionEngine.send_capacity(broker, sender, context)

    assert {^broker, [{:complete, :extra, {:error, :send_not_admitted}}]} =
             SessionEngine.step(broker, {:command, :extra, {:send, sender, "extra", []}}, context)

    assert {^client, [{:complete, :demand, {:error, :demand_not_admitted}}]} =
             SessionEngine.step(client, demand, context)

    {client, sent} =
      SessionEngine.step(
        client,
        {:command, :done, {:settle, token, %Outcome.Accepted{}}},
        context
      )

    [{_, disposition, _}] = emits(sent)
    {broker, _} = SessionEngine.step(broker, {:peer, disposition, <<>>}, context)
    assert %{messages: 1} = SessionEngine.send_capacity(broker, sender, context)
    {_, events} = SessionEngine.step(acknowledge_all(client, sent), demand, context)
    assert {:complete, :demand, {:ok, 1}} in events
  end

  test "an oversized resume map fails local admission without emitting a partial map" do
    {client, _} = active()
    tags = for i <- 1..16, do: Value.binary(<<i::256>>)
    options = [address: Value.string("q"), resume_timeout: 30, resume_tags: tags]
    command = {:attach, identity("recover", :receiver), options}

    assert {^client, [{:complete, :attach, {:error, :attach_not_admitted}}]} =
             SessionEngine.step(client, {:command, :attach, command}, ctx(max_frame_size: 512))
  end

  test "an expired shared tag resumes as one aborted transfer when credit arrives" do
    [a, b] = tags = Enum.map(~w(a b), &Value.binary/1)
    {client, receiver, broker, sender} = resume_pair(tags, tags, durable_terminus: true)
    abort = {:abort_resume, sender, b}
    unknown = {:abort_resume, sender, Value.binary("unknown")}

    assert {^broker, [{:complete, :bad, {:error, :abort_not_admitted}}]} =
             SessionEngine.step(broker, {:command, :bad, unknown}, ctx())

    {waiting, events} = SessionEngine.step(broker, {:command, :expire, abort}, ctx())
    assert emits(events) == []
    assert waiting.links_by_identity[sender].resume_tags == tags

    assert {^waiting, [{:complete, :duplicate, {:error, :abort_not_admitted}}]} =
             SessionEngine.step(waiting, {:command, :duplicate, abort}, ctx())

    {broker, events} = SessionEngine.step(waiting, {:peer, peer_flow(0, 2, 100), <<>>}, ctx())
    assert [{_, pdu, <<>>}] = data_emits(events)
    assert {:complete, :expire, {:ok, :aborted}} in events
    assert pdu.delivery_tag == b and pdu.delivery_id == Value.uint(0)
    assert pdu.aborted == Value.boolean(true) and pdu.resume == Value.boolean(true)
    assert pdu.more == Value.boolean(false)
    assert broker.links_by_identity[sender].credit == 1
    assert broker.links_by_identity[sender].resume_tags == [a]
    assert broker.outgoing_by_id == %{}
    assert broker.operations == %{}
    assert broker.outgoing_bytes == 0

    assert {^broker, [{:complete, :stale, {:error, :abort_not_admitted}}]} =
             SessionEngine.step(broker, {:command, :stale, abort}, ctx())

    {client, _} =
      SessionEngine.step(client, {:command, :demand, {:demand, receiver, 2, 2_097_152}}, ctx())

    {client, effects} = SessionEngine.step(client, {:peer, wire_pdu(pdu), <<>>}, ctx())
    assert {:link_event, {:resume_aborted, receiver, b}} in effects
    assert deliveries(effects) == []
    assert client.incoming_reserved_slots == 1
    assert client.links_by_identity[receiver].resume_tags == [a]

    {broker, sent} =
      SessionEngine.step(
        broker,
        {:command, :old, {:send, sender, "body", [delivery_tag: a]}},
        ctx()
      )

    assert [{_, pdu, "body"}] = data_emits(sent)
    assert pdu.delivery_id == Value.uint(1)
    assert pdu.resume == Value.boolean(true)
    assert broker.links_by_identity[sender].resume_tags == []
    {_, received} = SessionEngine.step(client, {:peer, wire_pdu(pdu), "body"}, ctx())
    assert [{:delivery, _, _, "body", %{resumed: true, delivery_tag: ^a}}] = deliveries(received)
  end

  test "a fragmented recoverable delivery records one tag and an abort retracts it" do
    {client, receiver, _, _} = resume_pair([], [], durable_terminus: true)

    {client, _} =
      SessionEngine.step(client, {:command, :demand, {:demand, receiver, 1, 1_048_576}}, ctx())

    tag = Value.binary("p")
    first = transfer(0, 6, "p", true)
    {client, events} = SessionEngine.step(client, {:peer, first, "start"}, ctx())
    assert {:link_event, {:partial_started, receiver, tag}} in events
    assert deliveries(events) == []
    continuation = %Transfer{handle: Value.uint(0), more: Value.boolean(true)}
    {client, events} = SessionEngine.step(client, {:peer, continuation, "unused"}, ctx())
    refute {:link_event, {:partial_started, receiver, tag}} in events
    abort = %Transfer{handle: Value.uint(0), aborted: Value.boolean(true)}
    {client, events} = SessionEngine.step(client, {:peer, abort, <<>>}, ctx())
    assert {:link_event, {:partial_aborted, receiver, tag}} in events
    assert deliveries(events) == []
    assert client.incoming_reserved_slots == 0
    assert client.incoming_bytes == 0
  end

  test "aborting an in-progress resume forgets exactly its tag" do
    [a, b] = tags = Enum.map(~w(a b), &Value.binary/1)
    {client, receiver, _, _} = resume_pair(tags, tags)

    {client, _} =
      SessionEngine.step(client, {:command, :demand, {:demand, receiver, 2, 2_097_152}}, ctx())

    first = %{transfer(0, 6, "b", true) | resume: Value.boolean(true)}
    {client, _} = SessionEngine.step(client, {:peer, first, "partial"}, ctx())
    abort = %Transfer{handle: Value.uint(0), aborted: Value.boolean(true)}
    {client, events} = SessionEngine.step(client, {:peer, abort, <<>>}, ctx())

    assert [
             {:link_event, {:resume_aborted, ^receiver, ^b}},
             {:link_event, {:aborted, ^receiver, 6}} | _
           ] = events

    assert client.links_by_identity[receiver].resume_tags == [a]
    assert client.incoming_reserved_slots == 1
    assert client.incoming_bytes == 0
  end

  test "a complete Attach must fit the permanent control budget even when the peer allows more" do
    {state, _} = active()
    tags = for i <- 1..64, do: Value.binary(<<i::128>>)

    command =
      {:attach, identity("recover", :receiver),
       [address: Value.string("q"), resume_timeout: 60, resume_tags: tags]}

    context = Map.put(ctx(max_frame_size: 4096), :max_control_frame_bytes, 1024)

    assert {^state, [{:complete, :bad, {:error, :attach_not_admitted}}]} =
             SessionEngine.step(state, {:command, :bad, command}, context)
  end

  test "64 complete 32-byte tags cross a large Attach without truncation" do
    ctx = ctx(max_frame_size: 4096)
    tags = for i <- 1..64, do: Value.binary(<<i::256>>)

    {client, receiver, broker, sender} =
      resume_pair(tags, Enum.reverse(tags), [max_message_bytes: 64], ctx)

    assert client.links_by_identity[receiver].resume_tags == tags
    assert broker.links_by_identity[sender].resume_tags == Enum.reverse(tags)

    {client, events} =
      SessionEngine.step(client, {:command, :demand, {:demand, receiver, 64, 4096}}, ctx)

    assert {:complete, :demand, {:ok, 64}} in events
    assert client.incoming_reserved_slots == 64
    {broker, _} = SessionEngine.step(broker, {:peer, peer_flow(0, 64, 100), <<>>}, ctx)

    {client, broker} =
      Enum.reduce(tags, {client, broker}, fn tag, {client, broker} ->
        {broker, sent} =
          SessionEngine.step(
            broker,
            {:command, tag, {:send, sender, "body", [delivery_tag: tag]}},
            ctx
          )

        [{_, pdu, "body"}] = data_emits(sent)
        {client, delivered} = SessionEngine.step(client, {:peer, wire_pdu(pdu), "body"}, ctx)

        assert [{:delivery, ^receiver, _, "body", %{resumed: true, delivery_tag: ^tag}}] =
                 deliveries(delivered)

        {acknowledge_all(client, delivered), acknowledge_all(broker, sent)}
      end)

    assert map_size(client.incoming_by_id) == 64
    assert map_size(broker.outgoing_by_id) == 64
    assert broker.links_by_identity[sender].resume_tags == []
    assert client.links_by_identity[receiver].resume_prefix == nil
  end

  test "Received uses original section boundaries and resumes only the suffix including at EOF" do
    # First data section deliberately uses the non-compact binary constructor.
    raw = <<0, 83, 117, 176, 0, 0, 0, 2, 65, 66, 0, 83, 117, 160, 3, 67, 68, 69>>
    tag = Value.binary("tag")

    for {cut, section, offset} <- [{1, 0, 1}, {8, 0, 8}, {10, 1, 0}, {15, 1, 5}, {18, 2, 0}] do
      <<prefix::binary-size(cut), suffix::binary>> = raw
      {client, receiver, broker, sender} = resume_pair([{tag, prefix}], [tag])

      {client, _} =
        SessionEngine.step(client, {:command, :d, {:demand, receiver, 1, 1_048_576}}, ctx())

      {broker, _} = SessionEngine.step(broker, {:peer, peer_flow(0, 1, 100), <<>>}, ctx())

      {_, sent} =
        SessionEngine.step(
          broker,
          {:command, :send, {:send, sender, raw, [delivery_tag: tag]}},
          ctx()
        )

      assert [{_, pdu, ^suffix}] = data_emits(sent)

      assert pdu.state == %DeliveryState.Received{
               section_number: Value.uint(section),
               section_offset: Value.ulong(offset)
             }

      assert pdu.resume == Value.boolean(true)
      {client, effects} = SessionEngine.step(client, {:peer, wire_pdu(pdu), suffix}, ctx())
      assert [{:delivery, ^receiver, _, ^raw, %{resumed: true}}] = deliveries(effects)
      assert client.incoming_bytes == byte_size(raw)
      assert client.links_by_identity[receiver].resume_prefix == nil
    end
  end

  test "unknown and beyond-section positions cannot splice bytes or consume sender credit" do
    alias GravitonMQ.AMQP10.Codec.Message
    raw = <<0, 83, 117, 160, 2, 65, 66, 0, 83, 117, 160, 1, 67>>
    tag = Value.binary("t")

    pos = fn n, o ->
      %DeliveryState.Received{section_number: Value.uint(n), section_offset: Value.ulong(o)}
    end

    assert {:ok, 7} = Message.resume_offset(raw, pos.(0, 7))
    assert {:ok, 7} = Message.resume_offset(raw, pos.(1, 0))
    assert :error = Message.resume_offset(raw, pos.(0, 8))
    assert :error = Message.resume_offset(raw, pos.(1234, 1))
    assert :error = Message.received_position(:binary.copy("x", 65_537))
    {client, receiver, broker, sender} = resume_pair([{tag, binary_part(raw, 0, 5)}], [tag])

    {client, _} =
      SessionEngine.step(client, {:command, :d, {:demand, receiver, 1, 1_048_576}}, ctx())

    {broker, _} = SessionEngine.step(broker, {:peer, peer_flow(0, 1, 100), <<>>}, ctx())

    assert {^broker, [{:complete, :send, {:error, :send_not_admitted}}]} =
             SessionEngine.step(
               broker,
               {:command, :send, {:send, sender, <<0, 83, 117>>, [delivery_tag: tag]}},
               ctx()
             )

    pdu = %{transfer(0, 9, "t", false) | resume: Value.boolean(true), state: pos.(0, 4)}
    {_, events} = SessionEngine.step(client, {:peer, pdu, "bad"}, ctx())
    assert deliveries(events) == []
    assert Enum.any?(emits(events), &match?({_, %Detach{}, _}, &1))
    {_, events} = SessionEngine.step(client, {:peer, %{pdu | state: nil}, raw}, ctx())
    assert [{:delivery, ^receiver, _, ^raw, %{resumed: true}}] = deliveries(events)
  end

  test "position belongs to the first resumed frame, prefix is charged against message size" do
    prefix = <<0, 83, 117, 160, 3, 65>>
    tag = Value.binary("t")
    {client, receiver, _, _} = resume_pair([{tag, prefix}], [tag], max_message_bytes: 8)
    {client, _} = SessionEngine.step(client, {:command, :d, {:demand, receiver, 1, 8}}, ctx())
    {:ok, pos} = GravitonMQ.AMQP10.Codec.Message.received_position(prefix)
    pdu = %{transfer(0, 9, "t", true) | resume: Value.boolean(true), state: pos}
    {client, effects} = SessionEngine.step(client, {:peer, pdu, "B"}, ctx())
    assert {:link_event, {:partial_prefix, receiver, tag, prefix <> "B"}} in effects
    assert client.incoming_bytes == 7

    for {state, bytes} <- [{pos, "C"}, {nil, "CD"}] do
      cont = %Transfer{handle: Value.uint(0), state: state}
      {_, events} = SessionEngine.step(client, {:peer, cont, bytes}, ctx())
      assert deliveries(events) == []
      assert Enum.any?(emits(events), &match?({_, %Detach{}, _}, &1))
    end

    {_, events} =
      SessionEngine.step(client, {:peer, %Transfer{handle: Value.uint(0)}, "C"}, ctx())

    assert [{:delivery, ^receiver, _, raw, _}] = deliveries(events)
    assert raw == prefix <> "BC"
  end

  describe "durable publishing with receiver-settle-mode second" do
    test "Accepted is unsettled, both sides wait for the sender's final disposition" do
      {client, sender, broker, receiver} = publisher_pair(nil, nil)
      tag = Value.binary("publish")
      send = {:send, sender, "body", [delivery_tag: tag]}
      {client, events} = SessionEngine.step(client, {:command, :send, send}, ctx())
      [{_, transfer, "body"}] = data_emits(events)
      client = acknowledge_all(client, events)

      transfer = %{transfer | rcv_settle_mode: Value.ubyte(1)}
      {broker, events} = SessionEngine.step(broker, {:peer, wire_pdu(transfer), "body"}, ctx())
      [{:delivery, ^receiver, token, "body", _}] = deliveries(events)
      broker = acknowledge_all(broker, events)
      accepted = %Outcome.Accepted{}
      settle = {:command, :settle, {:settle, token, accepted}}
      {broker, events} = SessionEngine.step(broker, settle, ctx())
      [{receipt, outcome, <<>>}] = emits(events)
      assert outcome == disposition(0, accepted, false)
      {broker, result} = SessionEngine.step(broker, {:write_result, receipt, :ok}, ctx())
      refute complete?(result, :settle)
      assert broker.incoming_reserved_slots == 1

      {_, result} =
        SessionEngine.step(broker, {:command, :more, {:demand, receiver, 1, 1_048_576}}, ctx())

      assert {:complete, :more, {:error, :demand_not_admitted}} in result

      {client, events} = SessionEngine.step(client, {:peer, wire_pdu(outcome), <<>>}, ctx())
      refute complete?(events, :send)
      [{receipt, confirmation, <<>>}] = emits(events)
      assert confirmation == %{disposition(0, accepted, true) | role: Value.boolean(false)}
      {_, duplicate} = SessionEngine.step(client, {:peer, outcome, <<>>}, ctx())
      assert emits(duplicate) == []
      refute complete?(duplicate, :send)

      {failed, result} =
        SessionEngine.step(client, {:write_result, receipt, {:error, :closed}}, ctx())

      assert failed.phase == :closed

      assert {:complete, :send, {:error, {:outcome_known, accepted, {:write_failed, :closed}}}} in result

      {client, result} = SessionEngine.step(client, {:write_result, receipt, :ok}, ctx())
      assert {:complete, :send, {:ok, accepted}} in result
      assert client.outgoing_by_id == %{}

      for state <- [nil, accepted] do
        confirm = wire_pdu(%{confirmation | state: state})
        {settled, result} = SessionEngine.step(broker, {:peer, confirm, <<>>}, ctx())
        assert {:complete, :settle, {:ok, accepted}} in result
        assert settled.incoming_reserved_slots == 0
        assert settled.incoming_by_id == %{}
      end
    end

    test "only a fresh post-settlement Link grant clears the last tag fence" do
      {client, sender, _, _} = publisher_pair(nil, nil)
      tag = Value.binary("just-settled")
      send = {:send, sender, "body", [delivery_tag: tag]}
      {client, events} = SessionEngine.step(client, {:command, :send, send}, ctx())
      client = acknowledge_all(client, events)
      outcome = disposition(0, %Outcome.Accepted{}, false)
      {client, events} = SessionEngine.step(client, {:peer, outcome, <<>>}, ctx())
      [{receipt, _, _}] = emits(events)
      fresh = %{peer_flow(0, 1, 100) | delivery_count: Value.uint(1)}
      write = {:write_result, receipt, :ok}
      again = {:command, :new, {:send, sender, "new", [delivery_tag: tag]}}
      {settled, _} = SessionEngine.step(client, write, ctx())

      for pdu <- [peer_flow(0, 1, 100), %{fresh | link_credit: Value.uint(0)}] do
        {blocked, _} = SessionEngine.step(settled, {:peer, pdu, <<>>}, ctx())

        assert {^blocked, [{:complete, :new, {:error, :send_not_admitted}}]} =
                 SessionEngine.step(blocked, again, ctx())
      end

      for order <- [[write, {:peer, fresh, <<>>}], [{:peer, fresh, <<>>}, write]] do
        ready =
          Enum.reduce(order, client, fn event, state ->
            elem(SessionEngine.step(state, event, ctx()), 0)
          end)

        {_, events} = SessionEngine.step(ready, again, ctx())
        assert [{_, %Transfer{delivery_tag: ^tag, resume: nil}, "new"}] = data_emits(events)
      end
    end

    test "early sender confirmation, conflicting outcomes and premature receiver settlement fail" do
      {client, sender, broker, _} = publisher_pair(nil, nil)
      send = {:send, sender, "body", [delivery_tag: Value.binary("tag")]}
      {client, events} = SessionEngine.step(client, {:command, :send, send}, ctx())
      [{_, transfer, body}] = data_emits(events)
      {broker, events} = SessionEngine.step(broker, {:peer, transfer, body}, ctx())
      [{:delivery, _, token, _, _}] = deliveries(events)
      accepted = %Outcome.Accepted{}
      early = disposition(0, accepted, true)
      {closed, events} = SessionEngine.step(client, {:peer, early, <<>>}, ctx())
      assert closed.phase == :closed
      assert {:complete, :send, {:unknown, :invalid_disposition}} in events
      confirm = %{early | role: Value.boolean(false)}
      {closed, _} = SessionEngine.step(broker, {:peer, confirm, <<>>}, ctx())
      assert closed.phase == :closed
      settle = {:command, :settle, {:settle, token, accepted}}
      {queued, _} = SessionEngine.step(broker, settle, ctx(control_frames: 0))
      {closed, _} = SessionEngine.step(queued, {:peer, confirm, <<>>}, ctx())
      assert closed.phase == :closed
      {broker, _} = SessionEngine.step(broker, settle, ctx())

      {closed, events} =
        SessionEngine.step(broker, {:peer, %{confirm | state: %Outcome.Released{}}, <<>>}, ctx())

      assert closed.phase == :closed
      assert {:complete, :settle, {:unknown, :invalid_disposition}} in events
    end

    test "a disposition spanning an early or conflicting confirmation cannot retire any receipt" do
      {_, _, broker, receiver} = publisher_pair(nil, nil, 2)

      {broker, events} =
        SessionEngine.step(broker, {:peer, transfer(0, 0, "a", false), "A"}, ctx())

      [{:delivery, ^receiver, a, _, _}] = deliveries(events)

      {broker, events} =
        SessionEngine.step(broker, {:peer, transfer(0, 1, "b", false), "B"}, ctx())

      [{:delivery, ^receiver, b, _, _}] = deliveries(events)
      accepted = %Outcome.Accepted{}
      {broker, _} = SessionEngine.step(broker, {:command, :one, {:settle, a, accepted}}, ctx())
      range = %{disposition(0, accepted, true) | role: Value.boolean(false), last: Value.uint(1)}

      {conflict, _} =
        SessionEngine.step(broker, {:command, :two, {:settle, b, %Outcome.Released{}}}, ctx())

      for state <- [broker, conflict] do
        {closed, events} = SessionEngine.step(state, {:peer, range, <<>>}, ctx())
        assert closed.phase == :closed
        assert {:complete, :one, {:unknown, :invalid_disposition}} in events
        refute {:complete, :one, {:ok, accepted}} in events
      end
    end

    test "a shared terminal tag resumes by id alone with no replay or implicit send" do
      [tag, missing] = Enum.map(~w(shared missing), &Value.binary/1)
      {client, sender, broker, receiver} = publisher_pair([missing, tag], [{tag, :accepted}])
      assert client.links_by_identity[sender].resume_tags == [tag]
      assert broker.links_by_identity[receiver].resume_tags == [tag]

      {_, events} =
        SessionEngine.step(
          client,
          {:command, :fresh, {:send, sender, "new", [delivery_tag: missing]}},
          ctx()
        )

      assert {:complete, :fresh, {:error, :send_not_admitted}} in events

      {client, events} =
        SessionEngine.step(
          client,
          {:command, :resume, {:send, sender, "original", [delivery_tag: tag]}},
          ctx()
        )

      [{_, pdu, <<>>}] = data_emits(events)
      pdu = wire_pdu(pdu)
      assert pdu.resume == Value.boolean(true)
      assert pdu.state == %Outcome.Accepted{}
      assert pdu.more == Value.boolean(false)

      for state <- [nil, %Outcome.Accepted{}] do
        {_, events} = SessionEngine.step(broker, {:peer, %{pdu | state: state}, <<>>}, ctx())

        assert [{:delivery, ^receiver, _, <<>>, %{resumed: true, delivery_tag: ^tag}}] =
                 deliveries(events)
      end

      for {bad, bytes} <- [
            {pdu, "original"},
            {%{pdu | state: nil}, "original"},
            {%{pdu | more: Value.boolean(true)}, <<>>},
            {%{pdu | state: %Outcome.Released{}}, <<>>},
            {%{pdu | rcv_settle_mode: Value.ubyte(0)}, <<>>},
            {transfer(0, 0, "new", false), "new"}
          ] do
        {_, events} = SessionEngine.step(broker, {:peer, bad, bytes}, ctx())
        assert deliveries(events) == []
        assert {:link_event, {:refused, receiver, :unsupported_transfer}} in events
      end

      {closed, _} =
        SessionEngine.step(
          client,
          {:peer, disposition(0, %Outcome.Released{}, false), <<>>},
          ctx()
        )

      assert closed.phase == :closed
    end

    test "an interrupted tag blocks fresh publications until it resumes or aborts" do
      tag = Value.binary("held")
      prefix = <<0, 83, 117, 160, 3, 65>>
      {_, _, broker, receiver} = publisher_pair([tag], [{tag, prefix}])
      fresh = transfer(0, 0, "fresh", false)
      {_, effects} = SessionEngine.step(broker, {:peer, fresh, "body"}, ctx())
      assert {:link_event, {:refused, receiver, :unsupported_transfer}} in effects

      resume = %{transfer(0, 0, "held", false) | resume: Value.boolean(true)}
      {:ok, pos} = GravitonMQ.AMQP10.Codec.Message.received_position(prefix)
      {_, events} = SessionEngine.step(broker, {:peer, %{resume | state: pos}, "BC"}, ctx())
      assert [{:delivery, ^receiver, _, raw, %{resumed: true}}] = deliveries(events)
      assert raw == prefix <> "BC"

      abort = %{resume | aborted: Value.boolean(true)}
      {broker, events} = SessionEngine.step(broker, {:peer, abort, <<>>}, ctx())

      assert [{:publication_aborted, ^receiver, ^tag}] =
               for({:link_event, event} <- events, do: event)

      {broker, _} =
        SessionEngine.step(broker, {:command, :again, {:demand, receiver, 1, 1_048_576}}, ctx())

      {_, events} =
        SessionEngine.step(broker, {:peer, %{fresh | delivery_id: Value.uint(1)}, "body"}, ctx())

      assert [{:delivery, ^receiver, _, "body", _}] = deliveries(events)
    end

    test "a batch resumes out of order with independent terminal and partial states" do
      [a, b, c, missing] = Enum.map(~w(one prefix three missing), &Value.binary/1)
      prefix = <<0, 83, 117, 160, 3, 65>>
      records = [{c, :accepted}, {b, prefix}, {a, :accepted}]
      {client, sender, broker, receiver} = publisher_pair([a, b, missing, c], records, 16)
      assert client.links_by_identity[sender].resume_tags == [a, b, c]
      assert broker.links_by_identity[receiver].resume_tags == [c, b, a]
      assert broker.incoming_reserved_slots == 3
      {:ok, position} = GravitonMQ.AMQP10.Codec.Message.received_position(prefix)
      accepted = %Outcome.Accepted{}

      {client, broker} =
        for {tag, body, state, chunk} <- [
              {a, "old", accepted, <<>>},
              {c, "other", accepted, <<>>},
              {b, prefix <> "BC", position, "BC"}
            ],
            reduce: {client, broker} do
          {client, broker} ->
            send = {:send, sender, body, [delivery_tag: tag]}
            {client, events} = SessionEngine.step(client, {:command, tag, send}, ctx())
            [{_, pdu, ^chunk}] = data_emits(events)
            assert pdu.state == state
            assert pdu.resume == Value.boolean(true)
            {broker, received} = SessionEngine.step(broker, {:peer, wire_pdu(pdu), chunk}, ctx())

            assert [{:delivery, ^receiver, token, raw, %{delivery_tag: ^tag, resumed: true}}] =
                     deliveries(received)

            assert raw == if(tag == b, do: body, else: <<>>)

            {broker, settled} =
              SessionEngine.step(broker, {:command, tag, {:settle, token, accepted}}, ctx())

            {acknowledge_all(client, events),
             acknowledge_all(acknowledge_all(broker, received), settled)}
        end

      assert broker.incoming_reserved_slots == 3
      assert broker.links_by_identity[receiver].resume_prefix == nil
      assert broker.links_by_identity[receiver].resume_positions == %{}
      assert client.links_by_identity[sender].resume_positions == %{}
      range = %{disposition(0, accepted, true) | role: Value.boolean(false), last: Value.uint(1)}
      {broker, done} = SessionEngine.step(broker, {:peer, wire_pdu(range), <<>>}, ctx())
      assert {:complete, a, {:ok, accepted}} in done
      assert {:complete, c, {:ok, accepted}} in done
      refute complete?(done, b)
      assert broker.incoming_reserved_slots == 1
      assert broker.links_by_identity[receiver].tag_to_delivery == %{b => 2}
      {broker, duplicate} = SessionEngine.step(broker, {:peer, range, <<>>}, ctx())
      refute complete?(duplicate, a)
      assert broker.incoming_reserved_slots == 1
    end

    test "16 durable receipts resume with one credit, even after a larger old sender offer" do
      # Old senders could persist untransmitted operations in a complete map.
      offered = for i <- 1..64, do: Value.binary(<<i>>)
      shared = Enum.take_every(offered, 4)
      records = Enum.map(shared, &{&1, :accepted})
      {client, sender, broker, receiver} = publisher_pair(offered, records, 16, max_pending: 1)
      assert client.links_by_identity[sender].resume_tags == shared
      assert broker.incoming_reserved_slots == 1

      broker =
        shared
        |> Enum.with_index()
        |> Enum.reduce(broker, fn {tag, id}, broker ->
          pdu = %{transfer(0, id, tag.value, false) | resume: Value.boolean(true)}
          {broker, events} = SessionEngine.step(broker, {:peer, wire_pdu(pdu), <<>>}, ctx())
          [{:delivery, ^receiver, token, <<>>, %{delivery_tag: ^tag}}] = deliveries(events)
          broker = acknowledge_all(broker, events)
          accepted = %Outcome.Accepted{}
          settle = {:command, tag, {:settle, token, accepted}}
          {broker, events} = SessionEngine.step(broker, settle, ctx())
          broker = acknowledge_all(broker, events)
          confirm = %{disposition(id, accepted, true) | role: Value.boolean(false)}
          {broker, done} = SessionEngine.step(broker, {:peer, confirm, <<>>}, ctx())
          assert {:complete, tag, {:ok, accepted}} in done
          assert broker.incoming_reserved_slots == 0
          demand = {:command, :more, {:demand, receiver, 16, 16 * 1_048_576}}
          {broker, events} = SessionEngine.step(broker, demand, ctx())
          assert {:complete, :more, {:ok, 1}} in events
          acknowledge_all(broker, events)
        end)

      assert broker.links_by_identity[receiver].resume_tags == []
    end

    test "credit is bounded by the batch size, available bytes and Session delivery slots" do
      for {options, expected} <- [
            {[], 4},
            {[max_message_bytes: 512], 16},
            {[max_incoming_deliveries: 2], 2},
            {[max_control_queue: 3], 3}
          ] do
        {client, sender, broker, receiver} = publisher_pair(nil, nil, 64, options)
        assert client.links_by_identity[sender].credit == expected
        assert broker.links_by_identity[receiver].credit == expected
        assert broker.incoming_reserved_slots == expected
        assert broker.incoming_reserved_bytes == expected * broker.options.max_message_bytes
      end
    end

    test "the entire batch of sender tags stays fenced through out of order settlement" do
      {client, sender, _, _} = publisher_pair(nil, nil, 3)
      tags = Enum.map(~w(a b c), &Value.binary/1)
      send = fn tag -> {:command, tag, {:send, sender, "body", [delivery_tag: tag]}} end

      client =
        Enum.reduce(tags, client, fn tag, client ->
          {client, events} = SessionEngine.step(client, send.(tag), ctx())
          assert [{_, %Transfer{delivery_tag: ^tag}, _}] = data_emits(events)
          acknowledge_all(client, events)
        end)

      client =
        Enum.reduce([2, 0, 1], client, fn id, client ->
          reply = disposition(id, %Outcome.Accepted{}, false)
          {client, events} = SessionEngine.step(client, {:peer, reply, <<>>}, ctx())
          acknowledge_all(client, events)
        end)

      assert client.outgoing_by_id == %{}
      {client, _} = SessionEngine.step(client, {:peer, peer_flow(0, 3, 100), <<>>}, ctx())

      for tag <- tags do
        assert {^client, [{:complete, ^tag, {:error, :send_not_admitted}}]} =
                 SessionEngine.step(client, send.(tag), ctx())
      end

      fresh = %{peer_flow(0, 3, 100) | delivery_count: Value.uint(3)}
      {client, _} = SessionEngine.step(client, {:peer, fresh, <<>>}, ctx())
      assert client.links_by_identity[sender].settled_tags == []
    end

    test "a partial credit drain preserves every tag awaiting recovery and reports the exact delta once" do
      [a, b, c] = tags = Enum.map(~w(a b c), &Value.binary/1)
      records = [{a, :accepted}, {b, :accepted}, c]
      {_, _, broker, receiver} = publisher_pair(tags, records, 3)
      drain = %{peer_flow(0, 0, 100) | drain: Value.boolean(true), delivery_count: Value.uint(2)}
      {broker, events} = SessionEngine.step(broker, {:peer, drain, <<>>}, ctx())
      assert {:link_event, {:publication_drained, receiver, 2}} in events
      assert broker.incoming_reserved_slots == 1
      assert broker.links_by_identity[receiver].resume_tags == tags
      assert broker.links_by_identity[receiver].credit == 1

      {broker, events} = SessionEngine.step(broker, {:peer, drain, <<>>}, ctx())
      assert events == []

      fresh = transfer(0, 0, "new", false)
      {_, events} = SessionEngine.step(broker, {:peer, fresh, "body"}, ctx())
      assert {:link_event, {:refused, receiver, :unsupported_transfer}} in events

      {broker, _} =
        SessionEngine.step(broker, {:peer, %{drain | delivery_count: Value.uint(3)}, <<>>}, ctx())

      assert broker.incoming_reserved_slots == 0

      {broker, events} =
        SessionEngine.step(broker, {:command, :again, {:demand, receiver, 8, 8_388_608}}, ctx())

      assert {:complete, :again, {:ok, 3}} in events
      assert broker.links_by_identity[receiver].resume_tags == tags
    end

    test "an aborted publication consumes one credit and fences only that tag" do
      {_, _, broker, receiver} = publisher_pair(nil, nil, 2)
      first = transfer(0, 0, "first", true)
      abort = %Transfer{handle: Value.uint(0), aborted: Value.boolean(true)}
      {broker, _} = SessionEngine.step(broker, {:peer, first, "bytes"}, ctx())
      {broker, events} = SessionEngine.step(broker, {:peer, abort, <<>>}, ctx())

      assert [{:publication_aborted, receiver, first.delivery_tag}] ==
               for({:link_event, event} <- events, do: event)

      assert broker.incoming_reserved_slots == 1

      {closed, _} =
        SessionEngine.step(broker, {:peer, transfer(0, 1, "first", false), "new"}, ctx())

      assert closed.phase == :closed

      {_, events} =
        SessionEngine.step(broker, {:peer, transfer(0, 1, "other", false), "new"}, ctx())

      assert [{:delivery, ^receiver, _, "new", _}] = deliveries(events)
    end

    test "an oversized mixed Attach can drop only the prefix position" do
      tags = for i <- 1..16, do: Value.binary(<<i::192>>)
      [partial | complete] = tags
      {client, sender, broker, receiver, token} = publisher_request(tags)
      records = Enum.map(complete, &{&1, :accepted})

      admit = fn item, context ->
        command = {:accept_link, receiver, token, [item | records]}
        {_, events} = SessionEngine.step(broker, {:command, :admit, command}, context)
        [{_, reply, <<>>}] = emits(events)
        reply
      end

      prefix = <<0, 83, 117, 160, 3, 65>>
      plain = admit.(partial, ctx())
      refute admit.({partial, prefix}, ctx()) == plain
      {:ok, bytes} = Performative.encode(plain)
      context = ctx(max_control_frame_bytes: byte_size(bytes) + 8)
      assert admit.({partial, prefix}, context) == plain

      {client, _} = SessionEngine.step(client, {:peer, wire_pdu(plain), <<>>}, ctx())
      link = client.links_by_identity[sender]
      assert link.resume_tags == tags
      assert link.resume_positions == Map.new(complete, &{&1, %Outcome.Accepted{}})
    end

    test "a malformed or oversized recovery cannot drop terminal outcomes" do
      tags = for i <- 1..17, do: Value.binary(<<i::256>>)
      [a, b | _] = tags
      {_, _, broker, receiver, token} = publisher_request(tags)
      records = Enum.map(tags, &{&1, :accepted})

      for {invalid, limit} <- [
            {[a, b], 1024},
            {[a, {b, "prefix"}], 1024},
            {[{a, :accepted}, {a, :accepted}], 1024},
            {[{a, :accepted}, a], 1024},
            {[{a, :accepted}, Map.put(a, :extra, :same_wire_tag)], 1024},
            {records, 1024},
            {tl(records), 512}
          ] do
        accept = {:command, :admit, {:accept_link, receiver, token, invalid}}

        assert {^broker, [{:complete, :admit, {:error, :link_not_admitted}}]} =
                 SessionEngine.step(broker, accept, ctx(max_frame_size: limit))
      end
    end

    test "one partial checkpoint replaces two events, including when no prefix fits" do
      {_, _, broker, receiver} = publisher_pair(nil, nil)
      first = transfer(0, 0, "tag", true)
      prefix = <<0, 83, 117, 160, 3, 65>>

      for {bytes, saved} <- [{prefix, prefix}, {<<>>, nil}] do
        {partial, effects} = SessionEngine.step(broker, {:peer, first, bytes}, ctx())

        assert [{:partial_checkpoint, receiver, first.delivery_tag, saved}] ==
                 for({:link_event, event} <- effects, do: event)

        override = %Transfer{handle: Value.uint(0), rcv_settle_mode: Value.ubyte(0)}
        {_, effects} = SessionEngine.step(partial, {:peer, override, "B"}, ctx())
        assert {:link_event, {:refused, receiver, :unsupported_transfer}} in effects
      end
    end
  end

  defp publisher_request(ours, options \\ []) do
    {client, _} = active()
    {broker, _} = active([peer_attach_policy: :defer] ++ options)
    sender = identity("publisher", :sender)

    opts = [
      address: Value.string("q"),
      resume_timeout: 30,
      durable_terminus: true,
      resume_tags: ours
    ]

    {client, events} =
      SessionEngine.step(client, {:command, :attach, {:attach, sender, opts}}, ctx())

    [{_, request, _}] = emits(events)
    assert request.rcv_settle_mode == Value.ubyte(1)
    client = acknowledge_all(client, events)

    {broker, [{:link_event, {:attach_requested, receiver, token, _}} | _]} =
      SessionEngine.step(broker, {:peer, wire_pdu(request), <<>>}, ctx())

    {client, sender, broker, receiver, token}
  end

  defp publisher_pair(ours, theirs, slots \\ 1, options \\ []) do
    {client, sender, broker, receiver, token} = publisher_request(ours, options)

    accept =
      if is_nil(theirs),
        do: {:accept_link, receiver, token},
        else: {:accept_link, receiver, token, theirs}

    {broker, events} = SessionEngine.step(broker, {:command, :admit, accept}, ctx())
    [{_, reply, _}] = emits(events)
    assert reply.rcv_settle_mode == Value.ubyte(1)
    {client, effects} = SessionEngine.step(client, {:peer, wire_pdu(reply), <<>>}, ctx())
    assert {:complete, :attach, {:ok, sender}} in effects
    broker = acknowledge_all(broker, events)

    {broker, events} =
      SessionEngine.step(
        broker,
        {:command, :demand, {:demand, receiver, slots, slots * 1_048_576}},
        ctx()
      )

    assert {:complete, :demand, {:ok, granted}} = List.keyfind(events, :complete, 0)

    {client, effects} =
      SessionEngine.step(client, {:peer, peer_flow(0, granted, 100), <<>>}, ctx())

    assert data_emits(effects) == []
    {client, sender, acknowledge_all(broker, events), receiver}
  end

  defp wire_pdu(pdu) do
    {:ok, wire} = Performative.encode(pdu)
    {:ok, decoded, <<>>} = Performative.decode(wire)
    decoded
  end

  defp resume_request(tags, options \\ [], context \\ ctx()) do
    {client, _} = active()
    receiver = identity("recover", :receiver)
    opts = [address: Value.string("q"), resume_timeout: 30, resume_tags: tags] ++ options

    {client, result} =
      SessionEngine.step(client, {:command, :attach, {:attach, receiver, opts}}, context)

    [{_, request, _}] = emits(result)
    {acknowledge_all(client, result), receiver, wire_pdu(request)}
  end

  defp resume_pair(ours, theirs, options \\ [], context \\ ctx()) do
    {client, receiver, request} = resume_request(ours, options, context)
    {broker, _} = active(peer_attach_policy: :defer)

    {broker, [{:link_event, {:attach_requested, sender, token, _}} | _]} =
      SessionEngine.step(broker, {:peer, request, <<>>}, context)

    accept =
      if is_nil(theirs),
        do: {:accept_link, sender, token},
        else: {:accept_link, sender, token, theirs}

    {broker, result} = SessionEngine.step(broker, {:command, :accept, accept}, context)
    [{_, reply, _}] = emits(result)
    {client, effects} = SessionEngine.step(client, {:peer, wire_pdu(reply), <<>>}, context)
    assert {:complete, :attach, {:ok, receiver}} in effects
    {client, receiver, acknowledge_all(broker, result), sender}
  end

  defp acknowledge_all(state, effects),
    do:
      Enum.reduce(emits(effects), state, fn {receipt, _, _}, state ->
        elem(SessionEngine.step(state, {:write_result, receipt, :ok}, ctx()), 0)
      end)

  defp live_delivery(state, identity, :sender) do
    {state, _} = SessionEngine.step(state, {:peer, peer_flow(9, 1, 100), <<>>}, ctx())

    {state, effects} =
      SessionEngine.step(state, {:command, :send, {:send, identity, "body", []}}, ctx())

    {acknowledge_all(state, effects), 0}
  end

  defp live_delivery(state, identity, :receiver) do
    {state, _} =
      SessionEngine.step(state, {:command, :demand, {:demand, identity, 1, 1_048_576}}, ctx())

    {state, _} =
      SessionEngine.step(state, {:peer, transfer(9, 100, "live", false), "body"}, ctx())

    {state, 100}
  end

  defp ctx(options \\ []) do
    Map.new(
      Keyword.merge(
        [
          now_ms: 0,
          generation: 0,
          max_frame_size: 1024,
          max_handle: 31,
          write_frames: 16,
          write_bytes: 65536,
          control_frames: 16,
          control_bytes: 65536
        ],
        options
      )
    )
  end

  defp active(options \\ []) do
    {:ok, state} = SessionEngine.new(1, 0, options)
    {state, effects} = SessionEngine.step(state, {:local_begin, :begin}, ctx())
    [{receipt, _, _}] = emits(effects)
    {state, _} = SessionEngine.step(state, {:write_result, receipt, :ok}, ctx())
    SessionEngine.step(%{state | remote_channel: 3}, {:peer_begin, peer_begin()}, ctx())
  end

  defp attached(role, options \\ []) do
    {state, _} = active(options)
    id = identity("link", role)

    {state, effects} =
      SessionEngine.step(
        state,
        {:command, :attach, {:attach, id, [address: Value.string("q")]}},
        ctx()
      )

    [{receipt, _, _}] = emits(effects)
    {state, _} = SessionEngine.step(state, {:write_result, receipt, :ok}, ctx())
    {state, _} = SessionEngine.step(state, {:peer, peer_attach(id, 9), <<>>}, ctx())
    {state, id}
  end

  defp peer_begin,
    do: %Begin{
      next_outgoing_id: Value.uint(100),
      incoming_window: Value.uint(100),
      outgoing_window: Value.uint(100),
      handle_max: Value.uint(31)
    }

  defp identity(name, role), do: {Value.string(name), role}

  defp all_outcomes,
    do:
      Value.array(
        :symbol,
        Enum.map(
          [
            "amqp:accepted:list",
            "amqp:rejected:list",
            "amqp:released:list",
            "amqp:modified:list"
          ],
          &Value.symbol/1
        )
      )

  defp peer_attach({name, role}, handle),
    do: %Attach{
      name: name,
      handle: Value.uint(handle),
      role: Value.boolean(role == :sender),
      snd_settle_mode: Value.ubyte(0),
      rcv_settle_mode: Value.ubyte(0),
      source: %Source{address: Value.string("q"), outcomes: all_outcomes()},
      target: %Target{address: Value.string("q")},
      initial_delivery_count: if(role == :receiver, do: Value.uint(0))
    }

  defp peer_flow(handle, credit, window),
    do: %Flow{
      next_incoming_id: Value.uint(0),
      incoming_window: Value.uint(window),
      next_outgoing_id: Value.uint(100),
      outgoing_window: Value.uint(100),
      handle: Value.uint(handle),
      delivery_count: Value.uint(0),
      link_credit: Value.uint(credit),
      drain: Value.boolean(false),
      echo: Value.boolean(false)
    }

  defp transfer(handle, id, tag, more),
    do: %Transfer{
      handle: Value.uint(handle),
      delivery_id: Value.uint(id),
      delivery_tag: Value.binary(tag),
      message_format: Value.uint(0),
      more: Value.boolean(more)
    }

  defp disposition(id, outcome, settled),
    do: %Disposition{
      role: Value.boolean(true),
      first: Value.uint(id),
      state: outcome,
      settled: Value.boolean(settled)
    }

  defp emits(effects),
    do: for({:emit, receipt, pdu, payload} <- effects, do: {receipt, pdu, payload})

  defp data_emits(effects),
    do: Enum.filter(emits(effects), fn {_, pdu, _} -> is_struct(pdu, Transfer) end)

  defp deliveries(effects), do: Enum.filter(effects, &match?({:delivery, _, _, _, _}, &1))
  defp complete?(effects, op), do: Enum.any?(effects, &match?({:complete, ^op, _}, &1))
end
