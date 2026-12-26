# A separate OS process with only client dependencies. stdin controls host
# ownership independently of the TCP traffic relayed by the parent test.
alias GravitonMQ.MQTTClient, as: Client

[directory, port] = System.argv()
{:ok, _} = Application.ensure_all_started(:graviton_mq_client)

{:ok, client} =
  Client.start_link(
    host: {127, 0, 0, 1},
    port: String.to_integer(port),
    client_id: "restart",
    observer: self(),
    max_deliveries: 1,
    max_inflight: 1,
    keep_alive: 0,
    connect_timeout: 3_000,
    session_expiry_interval: 120,
    handshake_timeout: 20_000,
    operation_timeout: 60_000,
    persistence: [directory: directory]
  )

identity = fn {uuid, id} -> Base.encode16(uuid) <> ":" <> Integer.to_string(id) end

receive do
  {:graviton_mq, ^client, {:connected, _}} -> IO.puts("CLIENT #{System.pid()}")
after
  20_000 -> raise "missing connection"
end

for line <- IO.stream(:stdio, :line) do
  case String.trim(line) do
    "SUBSCRIBE" ->
      {:ok, ref} = Client.subscribe(client, "q", qos: 2)

      receive do
        {:graviton_mq, ^client, {:operation, ^ref, {:ok, [2]}}} -> :ok
      after
        15_000 -> raise "missing SUBACK"
      end

    "PUBLISH " <> body ->
      {:ok, ref} = Client.publish(client, "q", body, qos: 2)

      receive do
        {:graviton_mq, ^client, {:operation_identity, ^ref, stable}} ->
          IO.puts("ID #{identity.(stable)}")
      after
        15_000 -> raise "missing stable ID"
      end

      if body == "next" do
        receive do
          {:graviton_mq, ^client, {:operation, ^ref, {:ok, :pubcomp}}} -> :ok
        after
          15_000 -> raise "follow-up publication did not complete"
        end
      end

    "RESULT" ->
      stable =
        receive do
          {:graviton_mq, ^client, {:recovered_operation, stable, :publish}} -> stable
        after
          15_000 -> raise "no recovered publication"
        end

      receive do
        {:graviton_mq, ^client, {:recovered_operation_result, ^stable, result}} ->
          IO.puts("RESULT #{identity.(stable)} #{inspect(result)}")
      after
        15_000 -> raise "no recovered result"
      end

    "RECLAIM " <> phase ->
      receive do
        {:graviton_mq, ^client, {:recovered_delivery, ref, %{payload: "once", qos: 2}, saved}} ->
          ^phase = Atom.to_string(saved)
          if saved == :await_host, do: :ok = Client.ack(client, ref)
      after
        15_000 -> raise "missing recovered ownership"
      end

    "RECEIVE " <> body ->
      :ok = Client.request(client, 1)

      receive do
        {:graviton_mq, ^client, {:delivery, ref, %{payload: actual, qos: 2}}} ->
          if body != "hold" do
            ^body = actual
            :ok = Client.ack(client, ref)
          else
            "once" = actual
          end
      after
        15_000 -> raise "missing delivery"
      end

    "EMPTY " <> _stage ->
      %{phase: :connected, pending: 0, deliveries: 0} = Client.status(client)

      receive do
        {:graviton_mq, ^client, {:recovered_delivery, _, _, _}} -> raise "unexpected recovery"
        {:graviton_mq, ^client, {:delivery, _, _}} -> raise "duplicate host delivery"
        {:graviton_mq, ^client, {:disconnected, _}} -> raise "unexpected disconnect"
      after
        0 -> :ok
      end
  end

  IO.puts("DONE " <> String.trim(line))
end
