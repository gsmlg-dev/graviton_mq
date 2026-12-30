defmodule GravitonMQ.Runtime.AMQP10.GroupPolicyTest do
  use ExUnit.Case, async: true

  alias GravitonMQ.Runtime.AMQP10.GroupPolicy

  @busy %{message_count: 4, ready_count: 2}
  @claims %{message_count: 2, ready_count: 0}

  defp samples(times) do
    Enum.reduce(times, {0, 0}, fn us, acc -> GroupPolicy.sample(acc, %{stats: %{sync_us: us}}) end)
  end

  test "a sustained sync cost needs both ready work and competing consumers" do
    refute GroupPolicy.adaptive?(samples([800, 800, 800]), 2, @busy)
    streaks = samples([800, 1_200, 4_000, 800])
    assert GroupPolicy.adaptive?(streaks, 2, @busy)
    refute GroupPolicy.adaptive?(streaks, 1, @busy)
    refute GroupPolicy.adaptive?(streaks, 2, %{@busy | ready_count: 1})
    refute GroupPolicy.adaptive?(streaks, 2, @claims)
    assert GroupPolicy.sample(streaks, nil) == {0, 0}
    assert GroupPolicy.sample(streaks, %{stats: %{bytes: 123}}) == {0, 0}
    assert GroupPolicy.sample(streaks, %{stats: %{sync_us: 799}}) == {0, 0}
  end

  test "two slow barriers still qualify independently and both counters saturate" do
    assert samples(List.duplicate(5_000, 100)) == {2, 4}
    assert GroupPolicy.adaptive?(samples([4_000, 4_000]), 2, @claims)
    refute GroupPolicy.adaptive?(samples([4_000, 3_999]), 2, @claims)
    refute GroupPolicy.adaptive?({2, 4}, 2, %{message_count: 1, ready_count: 1})
  end
end
