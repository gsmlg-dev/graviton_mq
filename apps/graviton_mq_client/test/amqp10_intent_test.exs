defmodule GravitonMQ.Client.AMQP10.IntentTest do
  use ExUnit.Case, async: true

  alias GravitonMQ.AMQP10.Value
  alias GravitonMQ.Client.AMQP10.Intent

  @a {"a", :sender}
  @b {"b", :receiver}

  defp declared do
    Intent.new()
    |> Intent.put_session(2, [])
    |> Intent.put_session(1, incoming_window: 8)
    |> Intent.put_link(1, @a, address: "q")
    |> Intent.put_link(1, @b, address: "r")
    |> Intent.put_link(9, {"orphan", :sender}, [])
  end

  test "declarations are bounded identities and options, removable by the host or peer" do
    intent = declared()
    assert Intent.counts(intent) == %{sessions: 2, links: 2}
    assert Intent.counts(Intent.drop_link(intent, 1, @a)) == %{sessions: 2, links: 1}
    assert Intent.counts(Intent.drop_session(intent, 1)) == %{sessions: 1, links: 0}
    refute Intent.pending?(intent, 1, nil)
  end

  test "only opted-in Links retain a delivery tag and require the original peer" do
    peer = Value.string("broker")
    tag = Value.binary("delivery")
    key = {:link, 1, @b}
    options = [address: Value.string("q"), resume_timeout: 30]
    ordinary = Intent.new() |> Intent.put_session(1, []) |> Intent.put_link(1, @b, [])
    assert Intent.put_tag(ordinary, 1, @b, tag) == ordinary
    assert Intent.same_peer?(ordinary, key, peer)
    intent = Intent.put_link(ordinary, 1, @b, options, peer)
    assert Intent.same_peer?(intent, key, peer)
    refute Intent.same_peer?(intent, key, nil)
    refute Intent.same_peer?(intent, key, Value.string("other"))
    assert {empty, _} = next_attach(intent)
    assert empty == Keyword.put(options, :resume_tags, [])

    intent = Intent.put_tag(intent, 1, @b, tag)
    {pending, interrupted} = next_attach(intent)
    assert pending == Keyword.put(options, :resume_tags, [tag])
    {^pending, retry} = next_attach(Intent.stop(interrupted))
    assert {^empty, _} = next_attach(Intent.drop_tag(intent, 1, @b, tag))
    {refused, _} = Intent.complete(retry, key, {:error, :refused})
    assert refused.sessions[1].resume == %{}
    assert Intent.counts(refused) == %{sessions: 1, links: 0}
  end

  test "repeated recovery keeps only common tags in original order without duplicates" do
    peer = Value.string("broker")
    options = [address: Value.string("q"), resume_timeout: 30, durable_terminus: true]
    tags = for n <- 1..16, do: Value.binary(<<n>>)
    [first, second, third | _] = tags

    intent =
      Intent.new()
      |> Intent.put_session(1, [])
      |> Intent.put_link(1, @b, options, peer)

    intent = Enum.reduce(tags, intent, &Intent.put_tag(&2, 1, @b, &1))
    {full, _} = next_attach(intent)
    assert full == Keyword.put(options, :resume_tags, tags)

    recovered =
      intent
      |> Intent.retain_tags(1, @b, [third, second, first, Value.binary("unknown")])
      |> Intent.put_tag(1, @b, third)
      |> Intent.drop_tag(1, @b, second)
      |> Intent.drop_tag(1, @b, second)

    {partial, _} = next_attach(recovered)
    assert partial == Keyword.put(options, :resume_tags, [first, third])
    assert Intent.drop_tag(recovered, 1, @a, first) == recovered
  end

  defp next_attach(intent) do
    {_, intent} = Intent.take(Intent.start(intent), 8)
    {intent, _} = Intent.complete(intent, {:session, 1}, {:ok, 1})
    {[{{:link, 1, @b}, {:session, 1, {:attach, @b, options}}}], intent} = Intent.take(intent, 8)
    {options, intent}
  end

  test "fresh demand targets only restored receivers and fences host requests until completion" do
    intent = declared() |> Intent.drop_session(2) |> Intent.start()
    {_, intent} = Intent.take(intent, 8)
    {intent, _} = Intent.complete(intent, {:session, 1}, {:ok, 1})
    {_, intent} = Intent.take(intent, 8)
    {sender, _} = Intent.complete(intent, {:link, 1, @a}, {:ok, @a}, {1, 4096})
    refute Intent.waiting?(sender)
    {failed, _} = Intent.complete(sender, {:link, 1, @b}, {:error, :refused}, {1, 4096})
    assert Intent.finished?(failed)
    {pending, _} = Intent.complete(sender, {:link, 1, @b}, {:ok, @b}, {1, 4096})
    assert Intent.pending?(pending, 1, @b)
    refute Intent.pending?(pending, 1, @a)
    assert Intent.restoring(pending) == 1
    assert {[], ended} = pending |> Intent.drop_link(1, @b) |> Intent.take(8)
    assert Intent.finished?(ended)

    assert {[{{:credit, 1, @b}, {:session, 1, {:demand, @b, 1, 4096}}}], intent} =
             Intent.take(pending, 8)

    {intent, _} = Intent.complete(intent, {:credit, 1, @b}, {:error, :demand_not_admitted})
    refute Intent.pending?(intent, 1, @b)
    assert Intent.finished?(intent)
    assert Intent.counts(intent) == %{sessions: 1, links: 2}
  end

  test "restoration opens Sessions in ascending order, then each Session's Links in order" do
    intent = Intent.start(declared())
    assert Intent.pending?(intent, 1, nil) and Intent.pending?(intent, 2, @a)
    assert Intent.restoring(intent) == 4

    assert {[{{:session, 1}, {:open_session, 1, [incoming_window: 8]}}], intent} =
             Intent.take(intent, 1)

    assert {[{{:session, 2}, {:open_session, 2, []}}], intent} = Intent.take(intent, 8)
    assert {[], intent} = Intent.take(intent, 8)

    assert {intent, [{{:session, 1}, {:ok, 1}}]} =
             Intent.complete(intent, {:session, 1}, {:ok, 1})

    refute Intent.pending?(intent, 1, nil)
    assert Intent.pending?(intent, 1, @a)

    assert {[
              {{:link, 1, @a}, {:session, 1, {:attach, @a, [address: "q"]}}},
              {{:link, 1, @b}, {:session, 1, {:attach, @b, [address: "r"]}}}
            ], intent} = Intent.take(intent, 8)

    {intent, _} = Intent.complete(intent, {:link, 1, @a}, {:ok, @a})

    {intent, [{{:link, 1, @b}, {:error, :refused}}]} =
      Intent.complete(intent, {:link, 1, @b}, {:error, :refused})

    refute Intent.finished?(intent)
    {intent, _} = Intent.complete(intent, {:session, 2}, {:ok, 2})
    assert Intent.finished?(intent)
    assert {%{restored: 3, failed: 1}, intent} = Intent.finish(intent)
    assert Intent.counts(intent) == %{sessions: 2, links: 1}
    refute Intent.finished?(intent)
  end

  test "a failed Session drops its Links with explicit reports; interruption keeps entries" do
    intent = Intent.start(declared())
    {_commands, intent} = Intent.take(intent, 8)

    assert {intent,
            [
              {{:session, 1}, {:unknown, :timeout}},
              {{:link, 1, @a}, {:error, :session_not_restored}},
              {{:link, 1, @b}, {:error, :session_not_restored}}
            ]} = Intent.complete(intent, {:session, 1}, {:unknown, :timeout})

    assert Intent.counts(intent) == %{sessions: 1, links: 0}
    intent = intent |> Intent.interrupt() |> Intent.stop()
    assert Intent.counts(intent) == %{sessions: 1, links: 0}
    refute Intent.waiting?(intent)
    assert {[{{:session, 2}, _}], _} = intent |> Intent.start() |> Intent.take(8)
  end
end
