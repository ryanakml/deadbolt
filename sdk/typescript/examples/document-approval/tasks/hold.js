export default async function task(_input, ctx) {
  ctx.logger.info("Research brief held for revision");
  return { published: false, message: "Held for revision" };
}
