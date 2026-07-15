import { shapeByFactType, type Fact } from '@vhs-plus/facts';

class FactQueueNode {
    previous: FactQueueNode | undefined = undefined;
    next: FactQueueNode | undefined = undefined;
    previousSample: FactQueueNode | undefined = undefined;
    nextSample: FactQueueNode | undefined = undefined;

    constructor(readonly fact: Fact) {}
}

/** FIFO fact storage with a second linked order for constant-time oldest-sample eviction. */
export class FactQueue {
    private head: FactQueueNode | undefined;
    private tail: FactQueueNode | undefined;
    private oldestSample: FactQueueNode | undefined;
    private newestSample: FactQueueNode | undefined;
    private size = 0;

    get length(): number {
        return this.size;
    }

    append(fact: Fact): void {
        const node = new FactQueueNode(fact);
        node.previous = this.tail;
        if (this.tail === undefined) {
            this.head = node;
        } else {
            this.tail.next = node;
        }
        this.tail = node;
        this.appendSample(node);
        this.size++;
    }

    prependAll(facts: readonly Fact[]): void {
        for (let index = facts.length - 1; index >= 0; index--) {
            const fact = facts[index];
            if (fact !== undefined) {
                this.prepend(fact);
            }
        }
    }

    takeAll(): Fact[] {
        const facts: Fact[] = [];
        let node = this.head;
        while (node !== undefined) {
            facts.push(node.fact);
            node = node.next;
        }
        this.head = undefined;
        this.tail = undefined;
        this.oldestSample = undefined;
        this.newestSample = undefined;
        this.size = 0;
        return facts;
    }

    dropOldestSample(): boolean {
        if (this.oldestSample === undefined) {
            return false;
        }
        this.remove(this.oldestSample);
        return true;
    }

    hasSamples(): boolean {
        return this.oldestSample !== undefined;
    }

    removeNewest(): boolean {
        if (this.tail === undefined) {
            return false;
        }
        this.remove(this.tail);
        return true;
    }

    private remove(node: FactQueueNode): void {
        if (node.previous === undefined) {
            this.head = node.next;
        } else {
            node.previous.next = node.next;
        }
        if (node.next === undefined) {
            this.tail = node.previous;
        } else {
            node.next.previous = node.previous;
        }
        if (shapeByFactType[node.fact.factType] === 'sample') {
            this.removeSample(node);
        }
        this.size--;
    }

    private prepend(fact: Fact): void {
        const node = new FactQueueNode(fact);
        node.next = this.head;
        if (this.head === undefined) {
            this.tail = node;
        } else {
            this.head.previous = node;
        }
        this.head = node;
        this.prependSample(node);
        this.size++;
    }

    private appendSample(node: FactQueueNode): void {
        if (shapeByFactType[node.fact.factType] !== 'sample') {
            return;
        }
        node.previousSample = this.newestSample;
        if (this.newestSample === undefined) {
            this.oldestSample = node;
        } else {
            this.newestSample.nextSample = node;
        }
        this.newestSample = node;
    }

    private prependSample(node: FactQueueNode): void {
        if (shapeByFactType[node.fact.factType] !== 'sample') {
            return;
        }
        node.nextSample = this.oldestSample;
        if (this.oldestSample === undefined) {
            this.newestSample = node;
        } else {
            this.oldestSample.previousSample = node;
        }
        this.oldestSample = node;
    }

    private removeSample(node: FactQueueNode): void {
        if (node.previousSample === undefined) {
            this.oldestSample = node.nextSample;
        } else {
            node.previousSample.nextSample = node.nextSample;
        }
        if (node.nextSample === undefined) {
            this.newestSample = node.previousSample;
        } else {
            node.nextSample.previousSample = node.previousSample;
        }
    }
}
