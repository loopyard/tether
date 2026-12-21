defmodule :tether do
  @moduledoc """
  Erlang entry points for `Tether`. Both languages use the same processes,
  options, messages and return values. Include the Elixir runtime and the
  `:tether` application in your release.

  Use `-behaviour(tether).` in a handler. The second argument is a map
  with the fields described in `t:Tether.Handler.peer/0`. Return the reply
  directly from `handle_call/2`. Tether ignores the return of `handle_cast/2`.
  `handle_stream/2` returns `{accept, Fun}` or `{refuse, Reason}`; see
  `Tether.Stream`.

  See the [Erlang supervisor and handler](https://github.com/loopyard/tether/blob/main/examples/tether_ping.erl).
  """

  @callback handle_call(Tether.message(), Tether.Handler.peer()) :: Tether.message()
  @callback handle_cast(Tether.message(), Tether.Handler.peer()) :: term()
  @callback handle_stream(Tether.message(), Tether.Handler.peer()) ::
              {:accept, (Tether.Stream.t() -> term())} | {:refuse, term()}
  @optional_callbacks handle_call: 2, handle_cast: 2, handle_stream: 2

  @doc "Child spec for a supervised listener. See `Tether.Listener` for options."
  @spec listener_child_spec(keyword()) :: Supervisor.child_spec()
  defdelegate listener_child_spec(options), to: Tether.Listener, as: :child_spec

  @doc "Child spec for a reconnecting client. See `Tether.Client` for options."
  @spec client_child_spec(keyword()) :: Supervisor.child_spec()
  defdelegate client_child_spec(options), to: Tether.Client, as: :child_spec

  @doc "Ask for a reply. The default timeout is 5000 ms. See `Tether.call/3`."
  @spec call(Tether.peer(), Tether.message()) :: {:ok, term()} | {:error, Tether.reason()}
  defdelegate call(peer, message), to: Tether

  @doc "Ask for a reply within a timeout. A timeout leaves the outcome unknown."
  @spec call(Tether.peer(), Tether.message(), timeout()) ::
          {:ok, term()} | {:error, Tether.reason()}
  defdelegate call(peer, message, timeout), to: Tether

  @doc "Queue a message locally. See `Tether.cast/3`."
  @spec cast(Tether.peer(), Tether.message()) :: :ok | {:error, Tether.reason()}
  defdelegate cast(peer, message), to: Tether

  @doc "Limit how long to wait for the local peer to accept a cast."
  @spec cast(Tether.peer(), Tether.message(), timeout()) :: :ok | {:error, Tether.reason()}
  defdelegate cast(peer, message, timeout), to: Tether

  @doc "Wait for earlier casts to be acknowledged. See `Tether.sync/2`."
  @spec sync(Tether.peer()) :: :ok | {:error, Tether.reason()}
  defdelegate sync(peer), to: Tether

  @doc "Wait for acknowledgements within a timeout. Refused casts count too."
  @spec sync(Tether.peer(), timeout()) :: :ok | {:error, Tether.reason()}
  defdelegate sync(peer, timeout), to: Tether

  @doc "Receive {tether, Ref, Event} for the current state and changes. See `Tether.watch/1`."
  @spec watch(Tether.peer()) :: reference()
  defdelegate watch(peer), to: Tether

  @doc "End a watch and flush its events from the caller's mailbox."
  @spec unwatch(reference()) :: :ok
  defdelegate unwatch(ref), to: Tether
end
