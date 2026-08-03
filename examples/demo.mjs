import { streamWithCommit } from "@toma.com/stream-commit";

const sources = [
  {
    name: "first",
    async *open() {
      yield { timing: 0 };
      throw new Error("Unavailable");
    },
  },
  {
    name: "second",
    async *open() {
      yield { timing: 5 };
      yield { audio: [1, 2] };
    },
  },
];
for await (const event of streamWithCommit(sources, {
  commitWhen: (e) => Boolean(e.audio?.length),
})) {
  console.log(JSON.stringify(event));
}
