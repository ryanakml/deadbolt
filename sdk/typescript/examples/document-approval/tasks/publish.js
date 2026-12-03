export default async function task({ brief }, ctx) {
  ctx.logger.info("Simulated publication of the research brief");
  return { published: true, message: brief };
}
