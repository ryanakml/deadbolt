export default async function task({ title, finding }) {
  return { brief: `${title}\n\n${finding}` };
}
