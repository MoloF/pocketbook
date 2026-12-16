// A CSS Module gives its class names, made unique by the build.
declare module '*.module.css' {
  const classes: Record<string, string>;
  export default classes;
}
