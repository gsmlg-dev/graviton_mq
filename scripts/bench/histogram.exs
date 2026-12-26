defmodule GravitonMQBench.Histogram do
  @moduledoc false
  # Integer upper bounds, exact through 127, then 64 bins per doubling.
  # The driver and each broker owner keep only counts for nonempty bins.
  import Bitwise

  def upper(n) when is_integer(n) and n >= 0 and n < 128, do: n

  def upper(n) when is_integer(n) and n >= 128,
    do: n ||| (1 <<< (trunc(:math.log2(n)) - 6)) - 1

  def add(bins, n), do: Map.update(bins, upper(n), 1, &(&1 + 1))

  def merge(left, right), do: Map.merge(left, right, fn _, a, b -> a + b end)

  def summary(bins) when map_size(bins) == 0, do: nil

  def summary(bins) do
    sorted = Enum.sort(bins)
    count = Enum.sum(Map.values(bins))
    rank = fn q -> nearest(sorted, div(count * q + 999, 1000)) end

    %{
      count: count,
      p50: rank.(500),
      p95: rank.(950),
      p99: rank.(990),
      p999: rank.(999),
      max: elem(List.last(sorted), 0)
    }
  end

  defp nearest([{upper, count} | _], rank) when rank <= count, do: upper
  defp nearest([{_, count} | rest], rank), do: nearest(rest, rank - count)
end
