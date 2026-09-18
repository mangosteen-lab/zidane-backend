from __future__ import annotations

import time
import uuid

from tests.test_control_plane import agent_receive, agent_receive_type


def person(client, name: str) -> tuple[dict[str, str], str]:
    """A fresh account, and its user id."""
    signup = client.post(
        "/api/v1/auth/signup",
        json={
            "email": f"{name}-{uuid.uuid4().hex[:8]}@example.test",
            "password": "organization-password-1",
            "display_name": name.title(),
        },
    ).json()
    return {"Authorization": f"Bearer {signup['access_token']}"}, signup["user"][
        "user_id"
    ]


def code(response) -> str:
    return response.json()["detail"]["error"]["code"]


def register(ws, client, headers, name: str) -> str:
    key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": name}
    ).json()["api_key"]
    ws.send_json(
        {
            "type": "REGISTER",
            "api_key": key,
            "name": name,
            "version": "1.0.0",
            "capacity": 2,
            "capabilities": {},
        }
    )
    return agent_receive(ws)["agent_id"]


def join(client, admin, member, member_id) -> None:
    invite = client.post("/api/v1/org/invites", headers=admin).json()["code"]
    assert (
        client.post(f"/api/v1/invites/{invite}/accept", headers=member).status_code
        == 201
    )
    assert (
        client.post(
            f"/api/v1/org/members/{member_id}/approve", headers=admin
        ).status_code
        == 200
    )


def test_an_organization_admits_people_through_an_approved_invite(client) -> None:
    """At most one organization each; an invite link asks, an admin decides."""
    ada, ada_id = person(client, "ada")
    bob, bob_id = person(client, "bob")

    assert client.get("/api/v1/org", headers=ada).json() == {
        "org": None,
        "membership": None,
    }
    created = client.post("/api/v1/orgs", headers=ada, json={"name": "Mangosteen"})
    assert created.status_code == 201
    mine = client.get("/api/v1/org", headers=ada).json()
    assert mine["org"]["name"] == "Mangosteen"
    assert mine["membership"]["role"] == "admin"

    # One organization each: founding a second is refused.
    again = client.post("/api/v1/orgs", headers=ada, json={"name": "Other"})
    assert again.status_code == 409
    assert code(again) == "org.already_member"

    invite = client.post("/api/v1/org/invites", headers=ada).json()
    assert client.get(f"/api/v1/invites/{invite['code']}", headers=bob).json()["org"][
        "name"
    ] == ("Mangosteen")
    assert [
        item["invite_id"]
        for item in client.get("/api/v1/org/invites", headers=ada).json()["items"]
    ] == [invite["invite_id"]]
    assert client.get("/api/v1/invites/not-a-code", headers=bob).status_code == 404

    accepted = client.post(f"/api/v1/invites/{invite['code']}/accept", headers=bob)
    assert accepted.status_code == 201
    assert accepted.json()["membership"]["status"] == "pending"
    # Waiting to be let in is not being in: nothing of the organization is visible yet.
    assert code(client.get("/api/v1/org/members", headers=bob)) == "org.not_found"
    shared = client.post(
        "/api/v1/rooms", headers=bob, json={"name": "x", "shared": True}
    )
    assert shared.status_code == 404
    # A pending request still counts as the one organization.
    assert code(client.post("/api/v1/orgs", headers=bob, json={"name": "B"})) == (
        "org.already_member"
    )

    pending = client.get("/api/v1/org/members", headers=ada).json()["items"]
    assert {(item["display_name"], item["status"]) for item in pending} == {
        ("Ada", "active"),
        ("Bob", "pending"),
    }
    approved = client.post(f"/api/v1/org/members/{bob_id}/approve", headers=ada)
    assert approved.json()["status"] == "active"

    # A member is not an admin.
    assert code(client.post("/api/v1/org/invites", headers=bob)) == "org.admin_required"
    assert client.get("/api/v1/org/members", headers=bob).status_code == 200

    # The only admin cannot leave people behind with nobody to run the organization.
    refused = client.delete(f"/api/v1/org/members/{ada_id}", headers=ada)
    assert code(refused) == "org.last_admin"
    assert code(
        client.patch(
            f"/api/v1/org/members/{ada_id}", headers=ada, json={"role": "member"}
        )
    ) == ("org.last_admin")
    assert (
        client.patch(
            f"/api/v1/org/members/{bob_id}", headers=ada, json={"role": "admin"}
        ).json()["role"]
        == "admin"
    )
    assert (
        client.delete(f"/api/v1/org/members/{ada_id}", headers=ada).status_code == 200
    )
    assert client.get("/api/v1/org", headers=ada).json()["org"] is None

    # Revoked links stop working.
    client.delete(f"/api/v1/org/invites/{invite['invite_id']}", headers=bob)
    assert (
        client.get(f"/api/v1/invites/{invite['code']}", headers=ada).status_code == 404
    )


def test_an_organization_has_one_room_everybody_is_in(client) -> None:
    """Founded with the organization, joined on approval, and never left or deleted."""
    ada, ada_id = person(client, "ada")
    bob, bob_id = person(client, "bob")
    client.post("/api/v1/orgs", headers=ada, json={"name": "Everyone"})

    rooms = client.get("/api/v1/rooms", headers=ada).json()["items"]
    default = [item for item in rooms if item["org_id"] and item["is_default"]]
    assert len(default) == 1
    room_id = default[0]["room_id"]
    assert default[0]["owner_id"] == ada_id
    # Founding one is being in it; nobody else is yet.
    assert [
        member["user_id"]
        for member in client.get(f"/api/v1/rooms/{room_id}", headers=ada).json()[
            "members"
        ]
    ] == [ada_id]

    invite = client.post("/api/v1/org/invites", headers=ada).json()["code"]
    client.post(f"/api/v1/invites/{invite}/accept", headers=bob)
    # Waiting to be let in is not being in the room either.
    assert client.get(f"/api/v1/rooms/{room_id}", headers=bob).status_code == 404
    client.post(f"/api/v1/org/members/{bob_id}/approve", headers=ada)
    assert sorted(
        member["user_id"]
        for member in client.get(f"/api/v1/rooms/{room_id}", headers=bob).json()[
            "members"
        ]
    ) == sorted([ada_id, bob_id])

    # Its membership is the organization's, so it is not edited a person at a time.
    assert (
        code(client.delete(f"/api/v1/rooms/{room_id}/members/{bob_id}", headers=bob))
        == "room.default"
    )
    assert (
        code(
            client.post(
                f"/api/v1/rooms/{room_id}/members",
                headers=ada,
                json={"user_id": bob_id},
            )
        )
        == "room.default"
    )
    # And it cannot be deleted, by its owner or by an admin.
    assert (
        code(client.delete(f"/api/v1/rooms/{room_id}", headers=ada)) == "room.default"
    )

    # It is a room otherwise: people talk in it and bring their own agents in.
    with client.websocket_connect("/ws/agent") as ws:
        agent = register(ws, client, bob, "everybot")
        assert (
            client.post(
                f"/api/v1/rooms/{room_id}/agents", headers=bob, json={"agent_id": agent}
            ).status_code
            == 201
        )
        topic = client.post(
            f"/api/v1/rooms/{room_id}/topics",
            headers=ada,
            json={"text": "@everybot hello all"},
        ).json()
        assert topic["deliveries"] == [agent]

    # Leaving the organization takes them out of it; the room itself stays.
    assert (
        client.delete(f"/api/v1/org/members/{bob_id}", headers=bob).status_code == 200
    )
    assert [
        member["user_id"]
        for member in client.get(f"/api/v1/rooms/{room_id}", headers=ada).json()[
            "members"
        ]
    ] == [ada_id]
    assert client.get(f"/api/v1/rooms/{room_id}", headers=bob).status_code == 404


def test_a_shared_room_lets_members_work_with_each_others_agents(client) -> None:
    """Anyone in the room may mention an agent in it; only its owner may add it."""
    ada, ada_id = person(client, "ada")
    bob, bob_id = person(client, "bob")
    eve, _ = person(client, "eve")
    client.post("/api/v1/orgs", headers=ada, json={"name": "Shared"})
    join(client, ada, bob, bob_id)

    room = client.post(
        "/api/v1/rooms", headers=ada, json={"name": "release", "shared": True}
    ).json()
    room_id = room["room_id"]
    assert room["org_id"] and room["member_count"] == 1

    # A member who has not been invited, and an outsider, see nothing.
    assert client.get(f"/api/v1/rooms/{room_id}", headers=bob).status_code == 404
    assert (
        client.get(f"/api/v1/rooms/{room_id}/messages", headers=eve).status_code == 404
    )
    # Only people in the organization can be invited.
    _, eve_id = person(client, "eve-two")
    assert (
        client.post(
            f"/api/v1/rooms/{room_id}/members", headers=ada, json={"user_id": eve_id}
        ).status_code
        == 404
    )
    invited = client.post(
        f"/api/v1/rooms/{room_id}/members", headers=ada, json={"user_id": bob_id}
    )
    assert [m["display_name"] for m in invited.json()["members"]] == ["Ada", "Bob"]
    assert room_id in [
        item["room_id"]
        for item in client.get("/api/v1/rooms", headers=bob).json()["items"]
    ]

    with (
        client.websocket_connect("/ws/agent") as ada_ws,
        client.websocket_connect("/ws/agent") as bob_ws,
    ):
        helper = register(ada_ws, client, ada, "helper")
        bobs_helper = register(bob_ws, client, bob, "Helper")

        # Nobody can bring somebody else's agent in.
        assert (
            client.post(
                f"/api/v1/rooms/{room_id}/agents",
                headers=bob,
                json={"agent_id": helper},
            ).status_code
            == 404
        )
        added = client.post(
            f"/api/v1/rooms/{room_id}/agents", headers=ada, json={"agent_id": helper}
        ).json()
        assert [(a["name"], a["owner"]["display_name"]) for a in added["agents"]] == [
            ("helper", "Ada")
        ]
        # A mention names one agent, so two of the same name cannot share a room.
        clash = client.post(
            f"/api/v1/rooms/{room_id}/agents",
            headers=bob,
            json={"agent_id": bobs_helper},
        )
        assert code(clash) == "room.agent_name_in_use"
        # Bob's own agents are not reachable from the room unless he adds them.
        topic = client.post(
            f"/api/v1/rooms/{room_id}/topics",
            headers=bob,
            json={"text": "@helper what changed since Friday?"},
        ).json()
        assert topic["deliveries"] == [helper]

        prompt = agent_receive_type(ada_ws, "PROMPT")
        assert prompt["conversation_id"] == topic["thread_id"]
        # The agent is told who is asking, and that it is not its owner.
        assert prompt["author"] == {
            "type": "user",
            "user_id": bob_id,
            "display_name": "Bob",
            "is_owner": False,
        }
        ada_ws.send_json(
            {
                "type": "PROMPT_EVENT",
                "delivery_id": prompt["delivery_id"],
                "conversation_id": topic["thread_id"],
                "event": "text",
                "text": "Two",
            }
        )
        ada_ws.send_json(
            {
                "type": "PROMPT_DONE",
                "delivery_id": prompt["delivery_id"],
                "conversation_id": topic["thread_id"],
                "status": "completed",
                "final_text": "Two merges.",
            }
        )
        for _ in range(60):
            replies = client.get(
                f"/api/v1/threads/{topic['thread_id']}/messages", headers=bob
            ).json()
            if any(item["author_type"] == "agent" for item in replies["items"]):
                break
            time.sleep(0.05)
        assert [item["text"] for item in replies["items"]][-1] == "Two merges."

        # Bob cannot read Ada's agent feed, but can watch the room's conversation.
        assert (
            client.get(f"/api/v1/agents/{helper}/events", headers=bob).status_code
            == 404
        )
        live = client.get(
            f"/api/v1/rooms/{room_id}/events",
            headers=bob,
            params={"conversation_id": topic["thread_id"]},
        ).json()["items"]
        assert [
            item.get("text") for item in live if item["type"] == "PROMPT_EVENT"
        ] == ["Two"]
        assert (
            client.get(
                f"/api/v1/rooms/{room_id}/events",
                headers=eve,
                params={"conversation_id": topic["thread_id"]},
            ).status_code
            == 404
        )

        # The owner sees what their agent was asked, by whom; nobody else does.
        activity = client.get(f"/api/v1/agents/{helper}/activity", headers=ada).json()
        assert [
            (item["requested_by"]["display_name"], item["text"], item["room_name"])
            for item in activity["items"]
        ] == [("Bob", "@helper what changed since Friday?", "release")]
        assert (
            client.get(f"/api/v1/agents/{helper}/activity", headers=bob).status_code
            == 404
        )
        # A room-mate may ask for the agent's face (it has none); a stranger may not.
        assert code(client.get(f"/api/v1/agents/{helper}/icon", headers=bob)) == (
            "agent.icon_not_found"
        )
        assert code(client.get(f"/api/v1/agents/{helper}/icon", headers=eve)) == (
            "resource.not_found"
        )

        # Only its starter or the room's managers may take a conversation from the rest.
        other_topic = client.post(
            f"/api/v1/rooms/{room_id}/topics", headers=ada, json={"text": "plan"}
        ).json()
        forbidden = client.delete(
            f"/api/v1/threads/{other_topic['thread_id']}", headers=bob
        )
        assert code(forbidden) == "thread.forbidden"
        # And only the room's owner or an admin may delete the room.
        assert code(client.delete(f"/api/v1/rooms/{room_id}", headers=bob)) == (
            "room.forbidden"
        )

        # The owner takes the agent out at any time; its room sessions are released.
        assert (
            client.delete(
                f"/api/v1/rooms/{room_id}/agents/{helper}", headers=ada
            ).status_code
            == 200
        )
        released = agent_receive_type(ada_ws, "DELETE_THREAD")
        assert released["conversation_id"] == topic["thread_id"]
        assert (
            client.post(
                f"/api/v1/threads/{topic['thread_id']}/messages",
                headers=bob,
                json={"text": "@helper still there?"},
            ).json()["dispatched"]
            == []
        )


def test_leaving_an_organization_hands_rooms_over_and_takes_agents_out(client) -> None:
    ada, ada_id = person(client, "ada")
    bob, bob_id = person(client, "bob")
    client.post("/api/v1/orgs", headers=ada, json={"name": "Handover"})
    join(client, ada, bob, bob_id)

    bobs_room = client.post(
        "/api/v1/rooms", headers=bob, json={"name": "bob's", "shared": True}
    ).json()["room_id"]
    adas_room = client.post(
        "/api/v1/rooms", headers=ada, json={"name": "ada's", "shared": True}
    ).json()["room_id"]
    client.post(
        f"/api/v1/rooms/{adas_room}/members", headers=ada, json={"user_id": bob_id}
    )

    # The room owner cannot simply leave: they delete it, or leave the organization.
    assert code(
        client.delete(f"/api/v1/rooms/{bobs_room}/members/{bob_id}", headers=bob)
    ) == ("room.owner")

    with client.websocket_connect("/ws/agent") as ws:
        agent = register(ws, client, bob, "bobbot")
        client.post(
            f"/api/v1/rooms/{adas_room}/agents", headers=bob, json={"agent_id": agent}
        )
        client.post(
            f"/api/v1/rooms/{adas_room}/messages",
            headers=ada,
            json={"text": "@bobbot hi"},
        )
        agent_receive_type(ws, "PROMPT")

        assert (
            client.delete(f"/api/v1/org/members/{bob_id}", headers=bob).status_code
            == 200
        )
        # The agent lets go of what it held for the room.
        assert agent_receive_type(ws, "DELETE_THREAD")["conversation_id"] == adas_room

    assert [
        item["room_id"]
        for item in client.get("/api/v1/rooms", headers=bob).json()["items"]
        if item["org_id"]
    ] == []
    # Bob's room is Ada's now, and she is in it.
    handed = client.get(f"/api/v1/rooms/{bobs_room}", headers=ada).json()
    assert handed["owner_id"] == ada_id and handed["can_manage"]
    assert client.get(f"/api/v1/rooms/{adas_room}", headers=ada).json()["agents"] == []

    # The last member leaving takes the organization and its rooms with them.
    assert (
        client.delete(f"/api/v1/org/members/{ada_id}", headers=ada).status_code == 200
    )
    assert client.get(f"/api/v1/rooms/{bobs_room}", headers=ada).status_code == 404
    assert (
        client.post("/api/v1/orgs", headers=bob, json={"name": "Next"}).status_code
        == 201
    )


def test_a_reply_reaches_whoever_spoke_last_and_says_it_was_picked_up(client) -> None:
    """Two things a room needs: an answer to "and the other one?", and a sign of life."""
    headers, _ = person(client, "rae")
    room_id = client.get("/api/v1/rooms", headers=headers).json()["items"][0]["room_id"]

    with client.websocket_connect("/ws/agent") as ws:
        agent = register(ws, client, headers, "picker")
        topic = client.post(
            f"/api/v1/rooms/{room_id}/topics",
            headers=headers,
            json={"text": "@picker which build broke?"},
        ).json()
        prompt = agent_receive_type(ws, "PROMPT")

        # Picked up, and said so on the message itself rather than nowhere.
        opening = client.get(
            f"/api/v1/threads/{topic['thread_id']}/messages", headers=headers
        ).json()["parent"]
        assert opening["reactions"] == {
            "👀": [{"id": agent, "name": "picker", "kind": "agent"}]
        }

        # The agent says what it is doing on the message itself, in its own emoji.
        ws.send_json(
            {"type": "REACT", "delivery_id": prompt["delivery_id"], "emoji": "🔨"}
        )
        # A word is not a reaction, and neither is a Mongo field path.
        ws.send_json(
            {"type": "REACT", "delivery_id": prompt["delivery_id"], "emoji": "working"}
        )
        ws.send_json(
            {"type": "REACT", "delivery_id": prompt["delivery_id"], "emoji": "a.b"}
        )
        for _ in range(60):
            marks = client.get(
                f"/api/v1/threads/{topic['thread_id']}/messages", headers=headers
            ).json()["parent"]["reactions"]
            if "🔨" in marks:
                break
            time.sleep(0.05)
        assert marks == {
            "👀": [{"id": agent, "name": "picker", "kind": "agent"}],
            "🔨": [{"id": agent, "name": "picker", "kind": "agent"}],
        }

        ws.send_json(
            {
                "type": "PROMPT_DONE",
                "delivery_id": prompt["delivery_id"],
                "conversation_id": topic["thread_id"],
                "status": "completed",
                "final_text": "the nightly one.",
            }
        )
        for _ in range(60):
            conversation = client.get(
                f"/api/v1/threads/{topic['thread_id']}/messages", headers=headers
            ).json()
            if conversation["items"]:
                break
            time.sleep(0.05)
        # Answered, so the delivery's own mark comes off. What the agent put there is
        # its own to take off: it said something by leaving it.
        assert conversation["parent"]["reactions"] == {
            "🔨": [{"id": agent, "name": "picker", "kind": "agent"}]
        }

        # Nobody is mentioned, and it still reaches the agent that has been answering.
        reply = client.post(
            f"/api/v1/threads/{topic['thread_id']}/messages",
            headers=headers,
            json={"text": "and the one before it?"},
        )
        assert reply.json()["dispatched"] == [agent]
        agent_receive_type(ws, "PROMPT")
        marked = client.get(
            f"/api/v1/threads/{topic['thread_id']}/messages", headers=headers
        ).json()["items"]
        assert marked[-1]["reactions"] == {
            "👀": [{"id": agent, "name": "picker", "kind": "agent"}]
        }


def test_anybody_who_can_read_a_message_can_react_to_it(client) -> None:
    """The same marks agents put on their work, from the people in the room."""
    ada, ada_id = person(client, "ada")
    bob, bob_id = person(client, "bob")
    client.post("/api/v1/orgs", headers=ada, json={"name": "Reacting"})
    join(client, ada, bob, bob_id)
    room_id = [
        item["room_id"]
        for item in client.get("/api/v1/rooms", headers=ada).json()["items"]
        if item["org_id"]
    ][0]
    topic = client.post(
        f"/api/v1/rooms/{room_id}/topics", headers=ada, json={"text": "ship on Friday?"}
    ).json()

    marked = client.post(
        f"/api/v1/messages/{topic['message_id']}/reactions",
        headers=bob,
        json={"emoji": "👍"},
    )
    assert marked.status_code == 201
    # Named, so a chip can say who is behind it rather than showing an id.
    assert marked.json()["reactions"] == {
        "👍": [{"id": bob_id, "name": "Bob", "kind": "user"}]
    }
    # The same emoji from somebody else joins it rather than replacing it.
    both = client.post(
        f"/api/v1/messages/{topic['message_id']}/reactions",
        headers=ada,
        json={"emoji": "👍"},
    ).json()["reactions"]["👍"]
    assert sorted(item["id"] for item in both) == sorted([ada_id, bob_id])

    # A word is not a reaction here either.
    assert code(
        client.post(
            f"/api/v1/messages/{topic['message_id']}/reactions",
            headers=bob,
            json={"emoji": "nice"},
        )
    ) == ("reaction.invalid")

    # Taking one off takes off your own: Ada's stays where Bob's was.
    left = client.delete(
        f"/api/v1/messages/{topic['message_id']}/reactions/%F0%9F%91%8D", headers=bob
    ).json()["reactions"]
    assert left == {"👍": [{"id": ada_id, "name": "Ada", "kind": "user"}]}

    # A stranger cannot reach the message at all.
    eve, _ = person(client, "eve")
    assert (
        client.post(
            f"/api/v1/messages/{topic['message_id']}/reactions",
            headers=eve,
            json={"emoji": "👍"},
        ).status_code
        == 404
    )


def test_a_display_name_can_be_changed_and_labels_what_a_person_wrote(client) -> None:
    headers, _ = person(client, "cy")
    assert (
        client.get("/api/v1/users/me", headers=headers).json()["display_name"] == "Cy"
    )
    renamed = client.patch(
        "/api/v1/users/me", headers=headers, json={"display_name": "Cyrus"}
    )
    assert renamed.json()["display_name"] == "Cyrus"
    room_id = client.get("/api/v1/rooms", headers=headers).json()["items"][0]["room_id"]
    client.post(
        f"/api/v1/rooms/{room_id}/messages", headers=headers, json={"text": "hi"}
    )
    items = client.get(f"/api/v1/rooms/{room_id}/messages", headers=headers).json()[
        "items"
    ]
    assert items[-1]["author_name"] == "Cyrus"
