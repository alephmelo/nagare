"use client";

import { Fragment } from "react";

const KEY = /^(\s*(?:-\s+)?)([\w.-][\w .-]*)(:)(?=\s|$)/;

export function YamlSource({ source }: { source: string }) {
  return (
    <pre className="yaml-source" aria-label="Workflow YAML source">
      <code>
        {source.split("\n").map((line, index) => {
          const key = KEY.exec(line);
          return (
            <Fragment key={index}>
              {line.trimStart().startsWith("#") ? (
                <span className="yaml-comment">{line}</span>
              ) : key ? (
                <>
                  {key[1]}
                  <span className="yaml-key">{key[2]}</span>
                  {line.slice(key[0].length - 1)}
                </>
              ) : (
                line
              )}
              {"\n"}
            </Fragment>
          );
        })}
      </code>
    </pre>
  );
}
