defmodule GravitonMQ.MQTT.Broker.Checkpoint do
  @moduledoc """
  Pure, versioned persistence projection for one MQTT 5.0 broker.

  Only protocol session responsibility is captured. Connections, authentication
  requests and credentials, write receipts and host process ownership are
  transient. The running owner must synchronize a checkpoint before interpreting
  the corresponding effects. This module performs no I/O and reads no clock.

  Existing offline deadlines count explicit wall-clock downtime. A formerly
  online connection is detected lost at recovery, when its offline expiry and
  Will delay start. Backward wall-clock movement rejects recovery. QoS0 live
  deliveries are transient; retained messages and QoS1/2 responsibility survive.
  """

  alias GravitonMQ.Core.CheckpointCodec
  alias GravitonMQ.MQTT.{Broker, Topic}
  alias GravitonMQ.MQTT.Codec.{Limits, Packet, Wire}
  alias GravitonMQ.MQTT.Packet.Publish

  @session ~w(principal token expiry expires_at will_id subscriptions incoming_qos2 deliveries next_packet_id online)a
  @subscription ~w(id options subscription_identifier shared)a
  @delivery ~w(id message qos phase release_order retain packet_id sending ever_sent delivered dispatch retry_at subscription_identifiers shared)a
  @v1_subscription ~w(id options)a
  @v1_delivery ~w(id message qos phase release_order retain packet_id sending ever_sent delivered dispatch retry_at)a
  @message ~w(topic payload qos retain properties encoded origin expires_at)a
  @will ~w(id principal client_id token packet encoded delay due status registered_at message bytes)a
  @uint64 18_446_744_073_709_551_615

  def capture(%Broker{} = machine, monotonic, wall)
      when is_integer(monotonic) and is_integer(wall) do
    snapshot = project(machine, monotonic, wall)

    with {:ok, _bytes} <- validate(snapshot, machine), do: {:ok, snapshot}
  end

  def capture(_, _, _), do: invalid()

  @doc """
  Prepares a changed persistence projection and its validated encoding together.

  The previous state must be the last validated projection of this owner.
  Changes confined to transient fields need no packet or ETF serialization.
  Reserve space for clock rebasing and loss of online connections on recovery.
  """
  def prepare(%Broker{} = machine, monotonic, wall, previous, max_bytes)
      when is_integer(monotonic) and is_integer(wall) and is_integer(max_bytes) do
    snapshot = project(machine, monotonic, wall)

    if snapshot.state === previous or preparing_publish?(snapshot.state, machine, previous) do
      :unchanged
    else
      {reserve, extra_items} = recovery_reserve(snapshot)
      max_bytes = min(max_bytes, 67_108_800) - reserve

      if max_bytes > 0 and extra_items < 500_000 do
        with {:ok, encoded} <- validate(snapshot, machine, max_bytes, 500_000 - extra_items),
             do: {:ok, snapshot.state, encoded}
      else
        {:error, :checkpoint_limits}
      end
    end
  end

  # Preparing a network publication allocates a transient authorization ID.
  # It cannot be acknowledged until the decision has run. Avoid a full disk
  # barrier for that ID alone. Still persist any concurrent expiry, routing
  # or session change and the next ID at the actual publication boundary.
  defp preparing_publish?(data, machine, %{next_id: prior} = previous)
       when data.next_id > prior do
    match?(
      %{kind: :publication, source: {:network, _, _}, decision: :pending},
      machine.operations[data.next_id - 1]
    ) and %{data | next_id: prior} === previous
  end

  defp preparing_publish?(_, _, _), do: false

  defp project(machine, monotonic, wall) do
    sessions =
      Map.new(machine.sessions, fn {id, session} ->
        deliveries =
          session.deliveries
          |> Enum.filter(&(&1.qos > 0))
          |> Enum.map(&%{&1 | sending: false, dispatch: nil, retry_at: nil})

        saved =
          session
          |> Map.take(@session -- [:online])
          |> Map.put(:online, session.connection != nil)
          |> Map.put(:deliveries, deliveries)

        {id, saved}
      end)

    wills =
      Map.new(machine.wills, fn {id, will} ->
        {id, %{will | status: if(will.status == :prepared, do: :due, else: will.status)}}
      end)

    %{
      version: 2,
      at_monotonic: monotonic,
      at_wall: wall,
      state: %{
        sessions: sessions,
        retained: machine.retained,
        wills: wills,
        next_id: machine.next_id
      }
    }
  end

  # A timestamp can become a full 64-bit ETF integer when rebased into
  # another VM. Reserve only the missing width so repeated restarts do not
  # charge the same space twice. Online sessions can acquire an expiry,
  # change true to false, and schedule a Will. On Session End, a moved shared
  # entry can acquire a new id, a subscription identifier and reset flags.
  defp recovery_reserve(%{state: data} = snapshot) do
    clocks = growth(snapshot.at_monotonic) + growth(snapshot.at_wall) + growth(data.next_id)
    retained = Enum.reduce(data.retained, 0, fn {_, msg}, n -> n + message_growth(msg) end)

    wills =
      Enum.reduce(data.wills, 0, fn {_, will}, n ->
        n + growth(will.registered_at) + growth(will.due) + message_growth(will.message)
      end)

    Enum.reduce(data.sessions, {clocks + retained + wills, 0}, fn {_, session}, {bytes, items} ->
      bytes = bytes + growth(session.expires_at) + if(session.online, do: 1, else: 0)

      Enum.reduce(session.deliveries, {bytes, items}, fn entry, {bytes, items} ->
        bytes = bytes + message_growth(entry.message)

        if session.online and session.expiry == 0 and entry.shared != nil do
          {bytes + 32, items + 1}
        else
          {bytes, items}
        end
      end)
    end)
  end

  defp message_growth(%{expires_at: value}) when is_integer(value), do: growth(value)
  defp message_growth(_), do: 0
  defp growth(value), do: :erlang.external_size(@uint64) - :erlang.external_size(value)

  def restore(%Broker{} = template, snapshot, monotonic, wall)
      when is_integer(monotonic) and is_integer(wall) do
    with snapshot = upgrade(snapshot),
         {:ok, _} <- validate(snapshot, template),
         :ok <- capabilities(snapshot.state, template.limits),
         true <- wall >= snapshot.at_wall do
      shift = monotonic - snapshot.at_monotonic - (wall - snapshot.at_wall)

      sessions =
        Map.new(snapshot.state.sessions, fn {id, saved} ->
          session =
            saved
            |> Map.delete(:online)
            |> Map.put(:connection, nil)
            |> Map.update!(:expires_at, &deadline(&1, shift))
            |> Map.update!(:deliveries, fn entries ->
              Enum.map(entries, &%{&1 | message: rebase_message(&1.message, shift)})
            end)

          {id, session}
        end)

      wills =
        Map.new(snapshot.state.wills, fn {id, will} ->
          {id,
           %{
             will
             | due: deadline(will.due, shift),
               registered_at: will.registered_at + shift,
               message: if(will.message, do: rebase_message(will.message, shift), else: nil)
           }}
        end)

      machine = %{
        template
        | sessions: sessions,
          retained:
            Map.new(snapshot.state.retained, fn {topic, message} ->
              {topic, rebase_message(message, shift)}
            end),
          wills: wills,
          next_id: snapshot.state.next_id,
          connections: %{},
          operations: %{},
          writes: %{},
          hosts: %{}
      }

      # Reuse the role's existing loss transition. Synthetic identities are
      # local pure data; neither the old socket identity nor a PID is restored.
      machine =
        Enum.reduce(snapshot.state.sessions, machine, fn {id, saved}, machine ->
          if saved.online do
            connection = {:recovered_connection, saved.token}
            session = %{machine.sessions[id] | connection: {connection, 0}}

            machine = %{
              machine
              | sessions: Map.put(machine.sessions, id, session),
                connections:
                  Map.put(machine.connections, connection, %{client_id: id, generation: 0})
            }

            {machine, []} =
              Broker.transition(
                machine,
                {:connection_down, connection, 0, :recovery_detected, monotonic}
              )

            machine
          else
            machine
          end
        end)

      {:ok, machine}
    else
      false -> {:error, :wall_clock_regressed}
      error -> error
    end
  end

  def restore(_, _, _, _), do: invalid()

  defp validate(snapshot, template, max_bytes \\ 67_108_800, max_items \\ 500_000) do
    with true <- keys?(snapshot, [:version, :at_monotonic, :at_wall, :state]),
         true <-
           snapshot.version == 2 and is_integer(snapshot.at_monotonic) and
             is_integer(snapshot.at_wall),
         data = snapshot.state,
         true <- keys?(data, [:sessions, :retained, :wills, :next_id]),
         true <- positive?(data.next_id),
         true <- is_map(data.sessions) and is_map(data.retained) and is_map(data.wills),
         true <-
           Enum.all?(data.sessions, fn {id, session} -> session?(id, session, data, template) end),
         true <-
           Enum.all?(data.retained, fn {topic, message} ->
             message?(message, template) and topic == message.topic and message.retain
           end),
         true <- Enum.all?(data.wills, fn {id, will} -> will?(id, will, data, template) end),
         :ok <- limits(data, template.limits),
         {:ok, bytes} <-
           CheckpointCodec.encode(snapshot, max_bytes: max_bytes, max_items: max_items) do
      {:ok, bytes}
    else
      {:error, reason} when reason in [:byte_limit, :item_limit, :checkpoint_limits] ->
        {:error, :checkpoint_limits}

      _ ->
        invalid()
    end
  end

  defp session?(id, session, data, template) do
    is_binary(id) and byte_size(id) in 1..65_535 and Wire.valid_utf8?(id) and
      keys?(session, @session) and positive?(session.token) and session.token < data.next_id and
      is_boolean(session.online) and uint32?(session.expiry) and timestamp?(session.expires_at) and
      (not session.online or session.expires_at == nil) and
      (session.will_id == nil or Map.has_key?(data.wills, session.will_id)) and
      is_map(session.subscriptions) and
      Enum.all?(session.subscriptions, fn {filter, sub} ->
        subscription?(filter, sub, data.next_id)
      end) and
      is_map(session.incoming_qos2) and
      Enum.all?(session.incoming_qos2, fn {id, marker} -> packet_id?(id) and marker == true end) and
      packet_id?(session.next_packet_id) and is_list(session.deliveries) and
      Enum.all?(session.deliveries, &delivery?(&1, data.next_id, template)) and
      unique?(Enum.map(session.deliveries, & &1.id)) and
      unique?(for entry <- session.deliveries, entry.packet_id != nil, do: entry.packet_id) and
      unique?(
        for entry <- session.deliveries, entry.release_order != nil, do: entry.release_order
      )
  end

  defp subscription?(filter, sub, next) do
    Topic.valid_subscription_filter?(filter) and keys?(sub, @subscription) and positive?(sub.id) and
      sub.id < next and subscription_identifier?(sub.subscription_identifier) and
      sub.shared == shared_of(filter) and
      keys?(sub.options, [:qos, :no_local, :retain_as_published, :retain_handling]) and
      sub.options.qos in 0..2 and is_boolean(sub.options.no_local) and
      is_boolean(sub.options.retain_as_published) and sub.options.retain_handling in 0..2 and
      (sub.shared == nil or sub.options.no_local == false)
  end

  defp delivery?(entry, next, template) do
    keys?(entry, @delivery) and positive?(entry.id) and entry.id < next and
      message?(entry.message, template) and entry.qos in [1, 2] and is_boolean(entry.retain) and
      entry.phase in [:publish, :pubrel] and
      ((entry.phase == :publish and entry.release_order == nil) or
         (entry.phase == :pubrel and entry.qos == 2 and packet_id?(entry.packet_id) and
            positive?(entry.release_order) and entry.release_order < next)) and
      (entry.packet_id == nil or packet_id?(entry.packet_id)) and
      is_boolean(entry.ever_sent) and (entry.packet_id == nil or entry.ever_sent) and
      entry.sending == false and entry.delivered == false and entry.dispatch == nil and
      entry.retry_at == nil and is_list(entry.subscription_identifiers) and
      Enum.all?(entry.subscription_identifiers, &(&1 != nil and subscription_identifier?(&1))) and
      (entry.shared == nil or match?({:shared, _, _}, Topic.parse_filter(entry.shared)))
  end

  defp message?(message, template) do
    keys?(message, @message) and timestamp?(message.expires_at) and
      is_binary(message.encoded) and byte_size(message.encoded) <= 268_435_460 and
      origin?(message.origin) and
      match?(
        {:ok, _},
        Packet.encode(
          %Publish{
            topic: message.topic,
            payload: message.payload,
            qos: message.qos,
            packet_id: if(message.qos == 0, do: nil, else: 1),
            retain: message.retain,
            properties: message.properties
          },
          # A stored message may be a resolved aliased publication: Maximum
          # Packet Size bounds wire packets only, so the protocol maximum
          # applies here. Wills keep the receive limit (never aliased).
          %Limits{template.codec | max_packet_size: 268_435_460}
        )
      )
  end

  defp will?(id, will, data, template) do
    positive?(id) and id < data.next_id and keys?(will, @will) and will.id == id and
      is_binary(will.client_id) and will.client_id != "" and positive?(will.token) and
      will.token < data.next_id and
      is_struct(will.packet, Publish) and
      match?({:ok, _}, Packet.encode(will.packet, template.codec)) and
      is_binary(will.encoded) and byte_size(will.encoded) <= template.limits.max_packet_size and
      uint32?(will.delay) and timestamp?(will.due) and is_integer(will.registered_at) and
      will.status in [:armed, :due] and
      ((will.status == :armed and will.due == nil) or
         (will.status == :due and is_integer(will.due))) and
      (will.message == nil or message?(will.message, template)) and positive?(will.bytes)
  end

  defp limits(data, limits) do
    entries = Enum.flat_map(data.sessions, fn {_, session} -> session.deliveries end)

    subscriptions =
      Enum.flat_map(data.sessions, fn {_, session} -> Map.to_list(session.subscriptions) end)

    bytes = fn messages ->
      Enum.sum(
        Enum.map(messages, &(byte_size(&1.encoded) + byte_size(&1.payload) + byte_size(&1.topic)))
      )
    end

    if map_size(data.sessions) <= limits.max_sessions and
         Enum.sum(
           Enum.map(data.sessions, fn {id, session} ->
             :erlang.external_size({id, session.principal})
           end)
         ) <= limits.max_session_bytes and
         length(subscriptions) <= limits.max_subscriptions and
         Enum.sum(Enum.map(subscriptions, fn {filter, _} -> byte_size(filter) end)) <=
           limits.max_subscription_bytes and
         length(entries) <= limits.max_pending_deliveries and
         bytes.(Enum.map(entries, & &1.message)) <= limits.max_pending_bytes and
         Enum.sum(
           Enum.map(data.sessions, fn {_, session} ->
             :erlang.external_size(session.incoming_qos2)
           end)
         ) <= limits.max_incoming_bytes and
         map_size(data.retained) <= limits.max_retained and
         bytes.(Map.values(data.retained)) <= limits.max_retained_bytes and
         map_size(data.wills) <= limits.max_wills and
         Enum.sum(Enum.map(data.wills, fn {_, will} -> will.bytes end)) <= limits.max_will_bytes,
       do: :ok,
       else: {:error, :checkpoint_limits}
  end

  # Owner decision Q10: persisted responsibility for a disabled feature fails
  # startup explicitly instead of being dropped.
  defp capabilities(data, limits) do
    subscriptions = for {_, session} <- data.sessions, {_, sub} <- session.subscriptions, do: sub
    entries = for {_, session} <- data.sessions, entry <- session.deliveries, do: entry

    cond do
      limits.subscription_identifiers == 0 and
          (Enum.any?(subscriptions, &(&1.subscription_identifier != nil)) or
             Enum.any?(entries, &(&1.subscription_identifiers != []))) ->
        {:error, :checkpoint_capability_mismatch}

      limits.shared_subscriptions == 0 and
          (Enum.any?(subscriptions, &(&1.shared != nil)) or
             Enum.any?(entries, &(&1.shared != nil))) ->
        {:error, :checkpoint_capability_mismatch}

      true ->
        :ok
    end
  end

  # Owner decision Q9: v1 is upgraded in memory at read time; the next commit
  # writes v2. Only an exact v1 shape is upgraded, so mislabelled data keeps
  # version 1 and fails validation.
  defp upgrade(%{version: 1, state: %{sessions: sessions} = data} = snapshot)
       when is_map(sessions) do
    if Enum.all?(sessions, fn {_id, session} -> v1_session?(session) end) do
      sessions =
        Map.new(sessions, fn {id, session} ->
          subscriptions =
            Map.new(session.subscriptions, fn {filter, sub} ->
              {filter, Map.merge(sub, %{subscription_identifier: nil, shared: nil})}
            end)

          deliveries =
            Enum.map(
              session.deliveries,
              &Map.merge(&1, %{subscription_identifiers: [], shared: nil})
            )

          {id, %{session | subscriptions: subscriptions, deliveries: deliveries}}
        end)

      %{snapshot | version: 2, state: %{data | sessions: sessions}}
    else
      snapshot
    end
  end

  defp upgrade(snapshot), do: snapshot

  defp v1_session?(%{subscriptions: subscriptions, deliveries: deliveries})
       when is_map(subscriptions) and is_list(deliveries),
       do:
         Enum.all?(subscriptions, fn {_filter, sub} -> keys?(sub, @v1_subscription) end) and
           Enum.all?(deliveries, &keys?(&1, @v1_delivery))

  defp v1_session?(_session), do: false

  defp shared_of(filter) do
    case Topic.parse_filter(filter) do
      {:shared, name, inner} -> {name, inner}
      _ -> nil
    end
  end

  defp subscription_identifier?(nil), do: true
  defp subscription_identifier?(value), do: is_integer(value) and value in 1..268_435_455

  defp rebase_message(message, shift),
    do: %{message | expires_at: deadline(message.expires_at, shift)}

  defp deadline(nil, _), do: nil
  defp deadline(value, shift), do: value + shift
  defp origin?({:network, id}), do: is_binary(id)
  defp origin?({:host, _}), do: true
  defp origin?(_), do: false
  defp timestamp?(nil), do: true
  defp timestamp?(value), do: is_integer(value)
  defp positive?(value), do: is_integer(value) and value in 1..@uint64
  defp uint32?(value), do: is_integer(value) and value in 0..0xFFFF_FFFF
  defp packet_id?(value), do: is_integer(value) and value in 1..65_535
  defp unique?(values), do: length(values) == MapSet.size(MapSet.new(values))

  defp keys?(value, keys),
    do:
      is_map(value) and not is_struct(value) and map_size(value) == length(keys) and
        Enum.all?(keys, &Map.has_key?(value, &1))

  defp invalid, do: {:error, :invalid_broker_checkpoint}
end
