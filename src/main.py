import asyncio
import uuid
import random

class Node:
    def __init__(self, node_id):
        self.node_id = node_id
        self.neighbors = set()
        self.proposals = {}
        self.votes = {}

    async def join_swarm(self, other_node):
        self.neighbors.add(other_node)
        other_node.neighbors.add(self)
        await self.sync_proposals(other_node)

    async def sync_proposals(self, other_node):
        for proposal_id, proposal in other_node.proposals.items():
            if proposal_id not in self.proposals:
                self.proposals[proposal_id] = proposal
                await self.broadcast_proposal(proposal)

    async def create_proposal(self, proposal):
        proposal_id = str(uuid.uuid4())
        self.proposals[proposal_id] = proposal
        await self.broadcast_proposal(proposal)

    async def broadcast_proposal(self, proposal):
        for neighbor in self.neighbors:
            await neighbor.receive_proposal(proposal)

    async def receive_proposal(self, proposal):
        proposal_id = proposal['id']
        if proposal_id not in self.proposals:
            self.proposals[proposal_id] = proposal
            await self.vote_on_proposal(proposal)

    async def vote_on_proposal(self, proposal):
        proposal_id = proposal['id']
        self.votes[proposal_id] = random.choice([True, False])
        await self.broadcast_vote(proposal_id, self.votes[proposal_id])

    async def broadcast_vote(self, proposal_id, vote):
        for neighbor in self.neighbors:
            await neighbor.receive_vote(proposal_id, vote)

    async def receive_vote(self, proposal_id, vote):
        if proposal_id in self.proposals:
            self.votes[proposal_id] = vote
            if all(vote is not None for vote in self.votes.values()):
                await self.tally_votes(proposal_id)

    async def tally_votes(self, proposal_id):
        proposal = self.proposals[proposal_id]
        yes_votes = sum(1 for vote in self.votes.values() if vote)
        no_votes = sum(1 for vote in self.votes.values() if not vote)
        if yes_votes > no_votes:
            print(f'Proposal "{proposal["title"]}" has been approved!')
        else:
            print(f'Proposal "{proposal["title"]}" has been rejected.')
        self.proposals.pop(proposal_id)
        self.votes.pop(proposal_id)

async def main():
    node1 = Node('node1')
    node2 = Node('node2')
    node3 = Node('node3')

    await node1.join_swarm(node2)
    await node2.join_swarm(node3)

    proposal1 = {'id': str(uuid.uuid4()), 'title': 'Increase funding for education'}
    await node1.create_proposal(proposal1)

    proposal2 = {'id': str(uuid.uuid4()), 'title': 'Reduce carbon emissions'}
    await node2.create_proposal(proposal2)

    await asyncio.gather(
        node1.run(),
        node2.run(),
        node3.run()
    )

if __name__ == '__main__':
    asyncio.run(main())