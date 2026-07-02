import { PlatformUnavailableError } from './errors';

type InvokeArgs = Record<string, unknown> | number[] | ArrayBuffer | Uint8Array;
type InvokeFn = <TReturn = unknown>(
    command: string,
    args?: InvokeArgs
) => Promise<TReturn>;

let invokeFn: InvokeFn | null = null;

async function webInvoke<TReturn = unknown>(
    command: string,
    args?: InvokeArgs
): Promise<TReturn> {
    const protocol = window.location.protocol;
    const host = window.location.host;
    const url = `${protocol}//${host}/api/invoke`;

    const response = await fetch(url, {
        method: 'POST',
        headers: {
            'Content-Type': 'application/json'
        },
        body: JSON.stringify({ command, args: args || null })
    });

    const result = await response.json();
    if (!result.success) {
        throw new PlatformUnavailableError(
            result.error || `Web command failed: ${command}`
        );
    }

    return result.data as TReturn;
}

async function loadInvoke(): Promise<InvokeFn> {
    if (invokeFn) {
        return invokeFn;
    }

    if (typeof window !== 'undefined' && !(window as any).__TAURI_INTERNALS__) {
        invokeFn = webInvoke as InvokeFn;
        return invokeFn;
    }

    try {
        const core = await import('@tauri-apps/api/core');
        invokeFn = core.invoke as InvokeFn;
        return invokeFn;
    } catch {
        invokeFn = webInvoke as InvokeFn;
        return invokeFn;
    }
}

export async function invokeTauri<TReturn = unknown>(
    command: string,
    args?: InvokeArgs
): Promise<TReturn> {
    const invoke = await loadInvoke();
    return invoke<TReturn>(command, args);
}
