import { create } from "@bufbuild/protobuf";
import {
  DurationSchema,
  FieldMaskSchema,
  TimestampSchema,
  timestampFromMs,
} from "@bufbuild/protobuf/wkt";
import { describe, expect, it } from "vitest";
import * as encoding from "kratos-ts/encoding";
import * as http from "kratos-ts/transport/http";
import { HelloRequestSchema, SubSchema } from "./gen/binding/test_pb.js";
import {
  CreateItemRequestSchema,
  GetItemRequestSchema,
  ItemKind,
  ItemSchema,
  UpdateItemRequestSchema,
} from "./gen/testservice/v1/testservice_pb.js";

const decoder = new TextDecoder("utf-8");
const encoder = new TextEncoder();

describe("encoding codecs and HTTP buildPath", () => {
  it("protojson emits unpopulated fields and ignores unknown fields", () => {
    const codec = encoding.getCodec("protojson");
    expect(codec).toBeDefined();

    const item = create(ItemSchema, { id: "1" });
    const raw = codec!.marshal(item, ItemSchema);
    const parsed = JSON.parse(decoder.decode(raw)) as Record<string, unknown>;
    expect(parsed.id).toBe("1");
    expect(parsed.name).toBe("");
    expect(parsed.kind).toBe("ITEM_KIND_UNSPECIFIED");

    const decoded = codec!.unmarshal(
      encoder.encode('{"id":"2","name":"book","unknownField":123}'),
      ItemSchema,
    ) as typeof item;
    expect(decoded.id).toBe("2");
    expect(decoded.name).toBe("book");

    const empty = codec!.unmarshal(new Uint8Array(0), ItemSchema) as typeof item;
    expect(empty.id).toBe("");
  });

  it("proto binary codec round-trips protobuf messages", () => {
    const codec = encoding.getCodec("proto");
    expect(codec).toBeDefined();

    const src = create(ItemSchema, { id: "9", name: "kratos", kind: ItemKind.BOOK });
    const data = codec!.marshal(src, ItemSchema);
    const dst = codec!.unmarshal(data, ItemSchema) as typeof src;
    expect(dst.id).toBe("9");
    expect(dst.name).toBe("kratos");
    expect(dst.kind).toBe(ItemKind.BOOK);
  });

  it("encodes and decodes form values and builds paths across all 3 body modes", () => {
    const ts = create(TimestampSchema, { seconds: 1700000000n, nanos: 123000000 });
    const dur = create(DurationSchema, { seconds: 5n, nanos: 500000000 });
    const req = create(GetItemRequestSchema, {
      id: "item-42",
      filter: { category: "sci-fi", minPrice: 10 },
      tags: ["a", "b"],
      labels: { env: "prod" },
      kind: ItemKind.BOOK,
      includeDeleted: true,
      token: new Uint8Array([0x00, 0xff]),
      since: ts,
      ttl: dur,
      limit: 25,
      rawSig: encoder.encode("sig"),
      readMask: create(FieldMaskSchema, { paths: ["item_name", "item_kind"] }),
    });

    // Mode 1: no body -> queryParams=true
    const path = http.buildPath("/v1/items/{id}", req, {
      schema: GetItemRequestSchema,
      queryParams: true,
    });
    const url = new URL(`http://localhost${path}`);
    expect(url.pathname).toBe("/v1/items/item-42");
    expect(url.searchParams.has("id")).toBe(false);
    expect(url.searchParams.get("filter.category")).toBe("sci-fi");
    expect(url.searchParams.get("filter.minPrice")).toBe("10");
    expect(url.searchParams.getAll("tags")).toEqual(["a", "b"]);
    expect(url.searchParams.get("labels[env]")).toBe("prod");
    expect(url.searchParams.get("kind")).toBe("ITEM_KIND_BOOK");
    expect(url.searchParams.get("includeDeleted")).toBe("true");
    // URL-safe base64 WITH '=' padding matching Go base64.URLEncoding & Python urlsafe_b64encode
    expect(url.searchParams.get("token")).toBe("AP8=");
    expect(url.searchParams.get("since")).toBe("2023-11-14T22:13:20.123Z");
    expect(url.searchParams.get("ttl")).toBe("5.500s");
    expect(url.searchParams.get("limit")).toBe("25");
    expect(url.searchParams.get("rawSig")).toBe(Buffer.from("sig").toString("base64"));
    expect(url.searchParams.get("readMask")).toBe("itemName,itemKind");

    // Reverse form decode round-trip!
    const decoded = encoding.decodeValues<typeof req>(url.searchParams, GetItemRequestSchema);
    expect(decoded.filter?.category).toBe("sci-fi");
    expect(decoded.filter?.minPrice).toBe(10);
    expect(decoded.tags).toEqual(["a", "b"]);
    expect(decoded.labels).toEqual({ env: "prod" });
    expect(decoded.kind).toBe(ItemKind.BOOK);
    expect(decoded.includeDeleted).toBe(true);
    expect(Array.from(decoded.token)).toEqual([0x00, 0xff]);
    expect(decoded.since?.seconds).toBe(1700000000n);
    expect(decoded.since?.nanos).toBe(123000000);
    expect(decoded.ttl?.seconds).toBe(5n);
    expect(decoded.ttl?.nanos).toBe(500000000);
    expect(decoded.limit).toBe(25);
    expect(decoder.decode(decoded.rawSig)).toBe("sig");
    expect(decoded.readMask?.paths).toEqual(["item_name", "item_kind"]);

    // Mode 2: body="*" -> no query params EXCEPT FieldMask
    const createReq = create(CreateItemRequestSchema, {
      item: { id: "1", name: "demo" },
      updateMask: create(FieldMaskSchema, { paths: ["item_name", "created_at"] }),
    });
    const createPath = http.buildPath("/v1/items", createReq, {
      schema: CreateItemRequestSchema,
      queryParams: false,
    });
    expect(createPath).toBe("/v1/items?updateMask=itemName,createdAt");

    // Mode 3: named body="item" -> omit item & item.* from query params
    const updReq = create(UpdateItemRequestSchema, {
      id: "99",
      force: true,
      item: { id: "99", name: "updated" },
    });
    const updPath = http.buildPath("/v1/items/{id}", updReq, {
      schema: UpdateItemRequestSchema,
      queryParams: true,
      omitFields: ["item"],
    });
    expect(updPath).toBe("/v1/items/99?force=true");

    // Unused timestampFromMs sanity
    expect(timestampFromMs(1700000000000).seconds).toBe(1700000000n);
  });

  it("matches go-kratos path_test.go compatibility edge cases", () => {
    const cases: Array<{
      template: string;
      req: ReturnType<typeof create<typeof HelloRequestSchema>> | null;
      queryParams?: boolean;
      omitFields?: string[];
      want: string;
    }> = [
      {
        template: "/helloworld/{name}",
        req: create(HelloRequestSchema, { name: "kratos" }),
        want: "/helloworld/kratos",
      },
      {
        template: "/helloworld/{name}",
        req: create(HelloRequestSchema, { name: "kratos", sub: create(SubSchema, { name: "go" }) }),
        queryParams: true,
        want: "/helloworld/kratos?sub.naming=go",
      },
      {
        template: "/v1/{name=publishers/*/books/*}",
        req: create(HelloRequestSchema, { name: "publishers/go/books/kratos" }),
        queryParams: true,
        want: "/v1/publishers/go/books/kratos",
      },
      {
        template: "/helloworld/{name}",
        req: create(HelloRequestSchema, { name: "kratos", sub: create(SubSchema, { name: "go" }) }),
        queryParams: true,
        omitFields: ["sub"],
        want: "/helloworld/kratos",
      },
      {
        template: "http://helloworld.Greeter/helloworld/{name}/sub/{sub.naming}",
        req: create(HelloRequestSchema, { name: "test", sub: create(SubSchema, { name: "2233!!!!" }) }),
        want: "http://helloworld.Greeter/helloworld/test/sub/2233!!!!",
      },
      {
        template: "http://helloworld.Greeter/helloworld/{name}/sub/{sub.naming}",
        req: null,
        want: "http://helloworld.Greeter/helloworld/{name}/sub/{sub.naming}",
      },
      {
        template: "http://helloworld.Greeter/helloworld/{}/sub/{sub.naming}",
        req: create(HelloRequestSchema, { name: "test", sub: create(SubSchema, { name: "hello" }) }),
        want: "http://helloworld.Greeter/helloworld/{}/sub/hello",
      },
      {
        template: "http://helloworld.Greeter/helloworld/{}/sub/{test_repeated}",
        req: create(HelloRequestSchema, {
          name: "test",
          sub: create(SubSchema, { name: "hello" }),
          testRepeated: ["123", "456"],
        }),
        want: "http://helloworld.Greeter/helloworld/{}/sub/123",
      },
      {
        template: "http://helloworld.Greeter/helloworld/sub/{sub.naming}",
        req: create(HelloRequestSchema, {
          sub: create(SubSchema, { name: "kratos" }),
          updateMask: create(FieldMaskSchema, { paths: ["name", "sub.naming"] }),
        }),
        want: "http://helloworld.Greeter/helloworld/sub/kratos?updateMask=name,sub.naming",
      },
      {
        template: "http://helloworld.Greeter/helloworld/{[name]}/[{sub.naming}]",
        req: create(HelloRequestSchema, { name: "test", sub: create(SubSchema, { name: "kratos" }) }),
        want: "http://helloworld.Greeter/helloworld/{[name]}/[kratos]",
      },
    ];

    for (const tc of cases) {
      const got = http.buildPath(tc.template, tc.req, {
        schema: HelloRequestSchema,
        queryParams: tc.queryParams,
        omitFields: tc.omitFields,
      });
      expect(got).toBe(tc.want);
    }
  });
});
