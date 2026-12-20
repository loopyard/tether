defmodule Tether.Application do
  @moduledoc false
  use Application

  # Tether.Memory: where `transport: :memory` listeners are found by
  # their address. Tether.Local: which socket files `transport: :local`
  # listeners in this BEAM hold, by path, with the file's inode.
  # Tether.Listening: which listeners in this BEAM hold what they were
  # asked to listen at, each with its supervisor, so one started again
  # can tell an address its own predecessor has yet to let go from one
  # that is taken. Tether.Listeners: each listener's registrar and
  # peers' supervisor, by name, and its peers under `{listener, id}`
  # (Tether.Listener). Tether.Watchers: each Tether.watch/1 (a
  # Tether.Watch), by its reference and by the name it watches, so a
  # peer started under that name is watched too. Tether.Transport.Lock: one `:local` listener at a
  # time works out whether a path is free.
  @impl true
  def start(_type, _args) do
    Tether.Callback.setup()

    Supervisor.start_link(
      [
        Tether.Transport.Lock,
        {Registry, keys: :unique, name: Tether.Memory},
        {Registry, keys: :duplicate, name: Tether.Local},
        {Registry, keys: :duplicate, name: Tether.Listening},
        {Registry, keys: :unique, name: Tether.Listeners},
        {Registry, keys: :duplicate, name: Tether.Watchers}
      ],
      strategy: :one_for_one,
      name: Tether.Supervisor
    )
  end
end
